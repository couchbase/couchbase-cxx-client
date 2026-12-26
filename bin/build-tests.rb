#!/usr/bin/env ruby
# frozen_string_literal: true

#  Copyright 2020-2021 Couchbase, Inc.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

require "etc"
require "fileutils"
require "rbconfig"
require "English"

$stdout.sync = true
$stderr.sync = true

class Object
  def to_b
    ![nil, false, 0, "", "0", "f", "F", "false", "FALSE", "off", "OFF", "no", "NO"].include?(self)
  end
end

def which(name, extra_location = [])
  ENV.fetch("PATH", "")
     .split(File::PATH_SEPARATOR)
     .prepend(*extra_location)
     .select { |path| File.directory?(path) }
     .map { |path| [path, name].join(File::SEPARATOR) + RbConfig::CONFIG["EXEEXT"] }
     .find { |file| File.executable?(file) }
end

def run(*args)
  args = args.compact.map(&:to_s)
  warn args.join(" ")
  ok = system(*args)
  status = $CHILD_STATUS
  yield(*args) if block_given?
  abort("#{args.join(' ')}\ncommand returned non-zero status: #{status.inspect}") unless ok
end

PROJECT_ROOT = Dir.pwd

CB_DEFAULT_CC = "cc"
CB_DEFAULT_CXX = "c++"
CB_CLANG = ENV.fetch("CB_CLANG", "clang")
CB_CLANGXX = ENV.fetch("CB_CLANGXX", "clang++")

CB_SANITIZER = ENV.fetch("CB_SANITIZER", "")
unless CB_SANITIZER.empty?
  CB_DEFAULT_CC = CB_CLANG
  CB_DEFAULT_CXX = CB_CLANGXX
end

cmake_extra_location = [
  'C:\Program Files\CMake\bin',
  'C:\Program Files\Microsoft Visual Studio\2022\Professional\Common7\IDE\CommonExtensions\Microsoft\CMake\CMake\bin',
  'C:\Program Files\Microsoft Visual Studio\2019\Professional\Common7\IDE\CommonExtensions\Microsoft\CMake\CMake\bin',
]
CB_CMAKE = ENV.fetch("CB_CMAKE", which("cmake", cmake_extra_location))

CB_CC = ENV.fetch("CB_CC", which(CB_DEFAULT_CC))
CB_CXX = ENV.fetch("CB_CXX", which(CB_DEFAULT_CXX))
# Default to the host's processor count. Combined with /MP (added by
# CMakeLists.txt for MSVC), this lets Windows agents use both axes of
# parallelism: --parallel N for MSBuild project-level fan-out, and /MP
# for cl.exe source-level fan-out within each project.
CB_NUMBER_OF_JOBS = ENV.fetch("CB_NUMBER_OF_JOBS", Etc.nprocessors.to_s).to_i
CB_CMAKE_BUILD_TYPE = ENV.fetch("CB_CMAKE_BUILD_TYPE", "Debug")
CB_CACHE_OPTION = ENV.fetch("CB_CACHE_OPTION", "ccache")

puts "RUBY_PLATFORM=#{RUBY_PLATFORM}"
puts "CB_CMAKE=#{CB_CMAKE}"
puts "CMAKE_GENERATOR=#{ENV.fetch('CMAKE_GENERATOR', '')}"
puts "CB_CMAKE_BUILD_TYPE=#{CB_CMAKE_BUILD_TYPE}"
puts "CB_NUMBER_OF_JOBS=#{CB_NUMBER_OF_JOBS}"
puts "CB_SANITIZER=#{CB_SANITIZER}"
if RUBY_PLATFORM !~ /mswin|mingw/
  puts "CB_CC=#{CB_CC}"
  puts "CB_CXX=#{CB_CXX}"
else
  puts "CB_CC=#{ENV.fetch('CB_CC', '')}" unless ENV.fetch("CB_CC", "").empty?
  puts "CB_CXX=#{ENV.fetch('CB_CXX', '')}" unless ENV.fetch("CB_CXX", "").empty?
end
puts "CB_CACHE_OPTION=#{CB_CACHE_OPTION}"

CB_CMAKE_EXTRAS = []
case CB_SANITIZER
when /asan|address/
  CB_CMAKE_EXTRAS << "-DENABLE_SANITIZER_ADDRESS=ON"
when /lsan|leak/
  CB_CMAKE_EXTRAS << "-DENABLE_SANITIZER_LEAK=ON"
when /ubsan|undefined_behaviour/
  CB_CMAKE_EXTRAS << "-DENABLE_SANITIZER_UNDEFINED_BEHAVIOUR=ON"
when /tsan|thread/
  CB_CMAKE_EXTRAS << "-DENABLE_SANITIZER_THREAD=ON"
when /msan|memory/
  CB_CMAKE_EXTRAS << "-DENABLE_SANITIZER_MEMORY=ON"
end

# BoringSSL ships no hand-written assembly for the Windows ARM64 target, so
# the crypto sources must be built in the portable C-only mode. The Windows
# ARM64 CI leg sets CB_OPENSSL_NO_ASM=1 (see .github/workflows/build.yml).
if ENV["CB_OPENSSL_NO_ASM"] == "1"
  CB_CMAKE_EXTRAS << "-DOPENSSL_NO_ASM=1"
end

# couchbase2:// (Protostellar/gRPC) support is opt-in because it needs gRPC and protobuf >= 3.15.
# Mirrors the CB_COUCHBASE2 switch in bin/build-tests. On Windows this is what gets the generated
# gRPC stubs compiled by MSVC at all -- see .github/workflows/build.yml.
unless ENV.fetch("CB_COUCHBASE2", "").empty?
  CB_CMAKE_EXTRAS << "-DCOUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2=ON"
end

# The FIT performer needs gRPC and OpenTelemetry's OTLP exporters need protobuf. The mingw job in
# .github/workflows/build.yml turns both off, as the wrappers bundling the core do. The bundled
# gRPC does not build with MinGW.
unless ENV.fetch("CB_FIT_PERFORMER", "1").to_b
  CB_CMAKE_EXTRAS << "-DCOUCHBASE_CXX_CLIENT_BUILD_FIT_PERFORMER=OFF"
end
unless ENV.fetch("CB_OPENTELEMETRY", "1").to_b
  CB_CMAKE_EXTRAS << "-DCOUCHBASE_CXX_CLIENT_BUILD_OPENTELEMETRY=OFF"
end

BUILD_DIR = if CB_SANITIZER.empty?
              File.join(PROJECT_ROOT, "cmake-build-tests")
            else
              File.join(PROJECT_ROOT, "cmake-build-tests-#{CB_SANITIZER}")
            end

FileUtils.rm_rf(BUILD_DIR, verbose: true) unless ENV["CB_PRESERVE_BUILD_DIR"].to_b
FileUtils.mkdir_p(BUILD_DIR, verbose: true)

Dir.chdir(BUILD_DIR) do
  if RUBY_PLATFORM =~ /mswin|mingw/
    # https://cmake.org/cmake/help/latest/variable/CMAKE_VS_WINDOWS_TARGET_PLATFORM_VERSION.html
    # https://github.com/actions/runner-images/blob/main/images/win/Windows2019-Readme.md#installed-windows-sdks
    # https://github.com/actions/runner-images/blob/main/images/win/Windows2022-Readme.md#installed-windows-sdks
    CB_CMAKE_EXTRAS << "-DCOUCHBASE_CXX_CLIENT_STATIC_BORINGSSL=ON" << "-DCMAKE_SYSTEM_VERSION=10.0.20348.0"
    CB_CMAKE_EXTRAS << "-DCMAKE_C_COMPILER=#{ENV['CB_CC']}" unless ENV.fetch("CB_CC", "").empty?
    CB_CMAKE_EXTRAS << "-DCMAKE_CXX_COMPILER=#{ENV['CB_CXX']}" unless ENV.fetch("CB_CXX", "").empty?
  else
    CB_CMAKE_EXTRAS << "-DCMAKE_C_COMPILER=#{CB_CC}" << "-DCMAKE_CXX_COMPILER=#{CB_CXX}"
  end
  run(CB_CMAKE,
      "-DCMAKE_BUILD_TYPE=#{CB_CMAKE_BUILD_TYPE}",
      "-DCOUCHBASE_CXX_CLIENT_BUILD_DOCS=OFF",
      "-DCOUCHBASE_CXX_CLIENT_BUILD_TESTS=ON",
      "-DCACHE_OPTION=#{CB_CACHE_OPTION}",
      *CB_CMAKE_EXTRAS,
      "-B", BUILD_DIR,
      "-S", PROJECT_ROOT)

  run(CB_CMAKE,
      "--build", BUILD_DIR,
      "--parallel", CB_NUMBER_OF_JOBS,
      "--config", CB_CMAKE_BUILD_TYPE,
      "--verbose")
end

if RUBY_PLATFORM =~ /mswin|mingw/
  cbc = Dir["#{BUILD_DIR}/**/cbc.exe"].first
  if File.exist?(cbc)
    rerun_with_cdb = lambda do |*args|
      # https://learn.microsoft.com/en-us/windows-hardware/drivers/debugger/gflags-overview
      # gflags = 'C:\Program Files (x86)\Windows Kits\10\Debuggers\x64\gflags.exe'
      cdb = 'C:\Program Files (x86)\Windows Kits\10\Debuggers\x64\cdb.exe'
      run(cdb, "-o", "-g", "-c", "~* kp;q", *args) if File.exist?(cdb)
    end
    run(cbc, "version", &rerun_with_cdb)
    run(cbc, "version", "--json", &rerun_with_cdb)
  end
else
  run("#{BUILD_DIR}/tools/cbc", "version")
  run("#{BUILD_DIR}/tools/cbc", "version", "--json")
end
