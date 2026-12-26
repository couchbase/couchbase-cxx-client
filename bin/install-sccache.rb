#!/usr/bin/env ruby
# frozen_string_literal: true

#  Copyright 2026-Present Couchbase, Inc.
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

# Downloads and verifies a pinned mozilla/sccache Windows release binary
# (x86_64 or aarch64), installs sccache.exe, and adds its directory to
# GITHUB_PATH. Replaces hendrikmuhs/ccache-action on Windows so workflows
# control cache sizing, server shutdown, and push-only saving via
# actions/cache directly (matching tests.yml and sanitizers.yml).
#
#   ruby bin/install-sccache.rb [--dest-dir DIR] [--target TRIPLE]
#   ruby bin/install-sccache.rb --self-test

require "digest"
require "fileutils"
require "net/http"
require "open3"
require "optparse"
require "rbconfig"
require "tmpdir"
require "uri"

module InstallSccache
  class Error < StandardError; end

  VERSION = "v0.23.0"
  # Official SHA256 checksums published alongside mozilla/sccache v0.23.0 release assets.
  CHECKSUMS = {
    "x86_64-pc-windows-msvc" => "46af930d69ee37e5a2153813d726b77597517c77a01d0744c56e2d19a4e7bc9d",
    "aarch64-pc-windows-msvc" => "bfba650b3f37e1df900818c7f6e719fca3e5c53bd53a175f6dd2eaf4b0b12bf2"
  }.freeze

  MAX_ATTEMPTS = 5
  MAX_REDIRECTS = 5

  module_function

  def detect_target(env: ENV, host_cpu: RbConfig::CONFIG["host_cpu"].to_s)
    proc_arch = env.fetch("PROCESSOR_ARCHITECTURE", "").downcase
    if proc_arch == "arm64" || host_cpu.downcase.match?(/arm64|aarch64/)
      "aarch64-pc-windows-msvc"
    else
      "x86_64-pc-windows-msvc"
    end
  end

  def archive_basename(target, version: VERSION)
    "sccache-#{version}-#{target}"
  end

  def download_url(target, version: VERSION)
    "https://github.com/mozilla/sccache/releases/download/#{version}/#{archive_basename(target, version: version)}.tar.gz"
  end

  def verify_sha256!(file_path, expected_hex)
    actual = Digest::SHA256.file(file_path).hexdigest
    unless actual.casecmp?(expected_hex)
      raise Error, "SHA256 mismatch for #{file_path}: expected #{expected_hex}, got #{actual}"
    end

    actual
  end

  def fetch_with_redirects(url, dest_path, limit: MAX_REDIRECTS)
    raise Error, "too many HTTP redirects for #{url}" if limit <= 0

    uri = URI(url)
    Net::HTTP.start(uri.host, uri.port, use_ssl: uri.scheme == "https",
                    open_timeout: 30, read_timeout: 120) do |http|
      req = Net::HTTP::Get.new(uri)
      req["User-Agent"] = "couchbase-cxx-client-ci"
      http.request(req) do |resp|
        case resp
        when Net::HTTPRedirection
          location = resp["location"]
          raise Error, "redirect without Location header from #{url}" unless location

          return fetch_with_redirects(URI.join(url, location).to_s, dest_path, limit: limit - 1)
        when Net::HTTPSuccess
          File.open(dest_path, "wb") do |f|
            resp.read_body { |chunk| f.write(chunk) }
          end
        else
          raise Error, "HTTP #{resp.code} downloading #{url}"
        end
      end
    end
  end

  def download_with_retries(url, dest_path, attempts: MAX_ATTEMPTS, sleep_base: 3)
    last_err = nil
    attempts.times do |attempt|
      begin
        fetch_with_redirects(url, dest_path)
        return
      rescue StandardError => e
        last_err = e
        warn "download attempt #{attempt + 1}/#{attempts} failed: #{e.message}"
        sleep(sleep_base * (attempt + 1)) if attempt + 1 < attempts
      end
    end
    raise Error, "failed to download #{url} after #{attempts} attempts: #{last_err}"
  end

  def extract_binary(archive_path, member_path, dest_file)
    FileUtils.mkdir_p(File.dirname(dest_file))
    Dir.mktmpdir("sccache-extract-") do |tmp|
      # Pass archive on stdin so neither Windows bsdtar nor MSYS2 GNU tar ever
      # sees a drive-letter colon in -f or -C.
      statuses = Open3.pipeline(["tar", "-xzf", "-", member_path], chdir: tmp, in: [archive_path, "rb"])
      unless statuses.all?(&:success?)
        raise Error, "tar failed extracting #{member_path} from #{archive_path} (exit #{statuses.map(&:exitstatus).join(',')})"
      end

      extracted = File.join(tmp, member_path)
      raise Error, "extracted binary missing: #{extracted}" unless File.file?(extracted)

      FileUtils.cp(extracted, dest_file)
      File.chmod(0o755, dest_file)
    end
  end

  def install!(dest_dir:, target: nil, version: VERSION, github_path: ENV["GITHUB_PATH"])
    target ||= detect_target
    expected_sha = CHECKSUMS[target]
    raise Error, "no pinned SHA256 for target #{target.inspect}" unless expected_sha

    dest_dir = File.expand_path(dest_dir)
    dest_bin = File.join(dest_dir, "sccache.exe")
    url = download_url(target, version: version)
    member = "#{archive_basename(target, version: version)}/sccache.exe"

    Dir.mktmpdir("sccache-download-") do |tmp|
      archive = File.join(tmp, "#{archive_basename(target, version: version)}.tar.gz")
      puts "Downloading #{url}"
      download_with_retries(url, archive)
      verify_sha256!(archive, expected_sha)
      extract_binary(archive, member, dest_bin)
    end

    if github_path && !github_path.empty?
      path_entry = RbConfig::CONFIG["host_os"] =~ /mswin|mingw|cygwin/ ? dest_dir.tr("/", "\\") : dest_dir
      File.open(github_path, "ab") { |f| f.write("#{path_entry}\n") }
    end

    puts "Installed sccache #{version} (#{target}) at #{dest_bin}"
    dest_bin
  end

  def self_test!
    assert = lambda do |cond, msg|
      raise Error, "self-test failed: #{msg}" unless cond
    end

    # 1. Target detection and URL construction
    assert.call(detect_target(env: { "PROCESSOR_ARCHITECTURE" => "AMD64" }, host_cpu: "x64") == "x86_64-pc-windows-msvc",
                "detect x64 target")
    assert.call(detect_target(env: { "PROCESSOR_ARCHITECTURE" => "ARM64" }, host_cpu: "x64") == "aarch64-pc-windows-msvc",
                "detect arm64 target")
    assert.call(download_url("x86_64-pc-windows-msvc").end_with?("/#{VERSION}/sccache-#{VERSION}-x86_64-pc-windows-msvc.tar.gz"),
                "download URL format")

    # 2. Checksum verification (positive and negative control)
    Dir.mktmpdir("install-sccache-test-") do |tmp|
      sample = File.join(tmp, "sample.bin")
      File.binwrite(sample, "sccache-fixture")
      good_sha = Digest::SHA256.hexdigest("sccache-fixture")
      assert.call(verify_sha256!(sample, good_sha) == good_sha, "accepts matching SHA256")

      raised = false
      begin
        verify_sha256!(sample, "0" * 64)
      rescue Error => e
        raised = e.message.include?("SHA256 mismatch")
      end
      assert.call(raised, "rejects mismatched SHA256")

      # 3. Tarball extraction via stdin pipeline (no drive-letter -f/-C)
      pkg_dir = File.join(tmp, "pkg")
      member = "sccache-test/sccache.exe"
      FileUtils.mkdir_p(File.join(pkg_dir, "sccache-test"))
      payload = (0..255).to_a.pack("C*") * 64
      File.binwrite(File.join(pkg_dir, member), payload)
      tarball = File.join(tmp, "sccache-test.tar.gz")
      st = Open3.pipeline(["tar", "-czf", "-", member], chdir: pkg_dir, out: [tarball, "wb"])
      assert.call(st.all?(&:success?), "created fixture tarball")

      dest_bin = File.join(tmp, "out", "sccache.exe")
      extract_binary(tarball, member, dest_bin)
      assert.call(File.binread(dest_bin) == payload, "extracted sccache.exe matches")
    end

    puts "install-sccache.rb self-test: OK"
  end
end

if $PROGRAM_NAME == __FILE__
  options = {
    dest_dir: File.join(ENV.fetch("USERPROFILE", ENV.fetch("HOME", ".")), ".local", "bin"),
    target: nil,
    self_test: false
  }

  OptionParser.new do |opts|
    opts.banner = "Usage: #{$PROGRAM_NAME} [--dest-dir DIR] [--target TRIPLE] [--self-test]"
    opts.on("--dest-dir DIR", "Directory to install sccache.exe into") { |v| options[:dest_dir] = v }
    opts.on("--target TRIPLE", "Release target triple") { |v| options[:target] = v }
    opts.on("--self-test", "Run built-in fixture checks") { options[:self_test] = true }
  end.parse!

  begin
    if options[:self_test]
      InstallSccache.self_test!
    else
      InstallSccache.install!(dest_dir: options[:dest_dir], target: options[:target])
    end
  rescue InstallSccache::Error => e
    warn "error: #{e.message}"
    exit 1
  end
end
