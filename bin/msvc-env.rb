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

# Initializes the MSVC developer environment via vswhere.exe + vcvarsall.bat
# and exports the resulting PATH additions and environment variables to
# GITHUB_PATH and GITHUB_ENV. Supports Visual Studio 2022, 2026+, x64, and
# ARM64 without hardcoding VS version numbers or component IDs.
#
#   ruby bin/msvc-env.rb [--arch x64|arm64]
#   ruby bin/msvc-env.rb --self-test

require "fileutils"
require "open3"
require "optparse"
require "rbconfig"
require "securerandom"
require "tmpdir"

module MsvcEnv
  class Error < StandardError; end

  SENTINEL = "__COUCHBASE_MSVC_ENV_BEGIN__"
  DEFAULT_VSWHERE = 'C:\Program Files (x86)\Microsoft Visual Studio\Installer\vswhere.exe'
  SUPPORTED_ARCHES = %w[x64 arm64 x86 x64_arm64 x64_x86].freeze

  module_function

  def default_arch(env: ENV, host_cpu: RbConfig::CONFIG["host_cpu"].to_s)
    proc_arch = env.fetch("PROCESSOR_ARCHITECTURE", "").downcase
    return "arm64" if proc_arch == "arm64" || host_cpu.downcase.match?(/arm64|aarch64/)

    "x64"
  end

  def find_vcvarsall(vswhere_bin: DEFAULT_VSWHERE)
    raise Error, "vswhere.exe not found at #{vswhere_bin}" unless File.file?(vswhere_bin)

    out, err, status = Open3.capture3(vswhere_bin, "-all", "-products", "*", "-sort", "-property", "installationPath")
    raise Error, "vswhere.exe failed (exit #{status.exitstatus}): #{err.strip}" unless status.success?

    candidates = out.lines(chomp: true).map(&:strip).reject(&:empty?)
    candidates.each do |install_path|
      vcvars = File.join(install_path, "VC", "Auxiliary", "Build", "vcvarsall.bat")
      return vcvars if File.file?(vcvars)
    end

    raise Error, "no Visual Studio installation with VC\\Auxiliary\\Build\\vcvarsall.bat found (checked: #{candidates.join(', ')})"
  end

  def parse_set_output(output)
    lines = output.gsub("\r\n", "\n").lines(chomp: true)
    marker_idx = lines.index { |line| line.strip == SENTINEL }
    raise Error, "vcvarsall output missing sentinel #{SENTINEL}" unless marker_idx

    parsed = {}
    lines[(marker_idx + 1)..].each do |line|
      next if line.empty? || line.start_with?("=")

      key, value = line.split("=", 2)
      next if key.nil? || key.empty? || value.nil?

      parsed[key] = value
    end
    parsed
  end

  def compute_diff(before_env, after_env)
    before_by_upper = {}
    before_env.each { |k, v| before_by_upper[k.upcase] = v }

    path_additions = []
    env_updates = {}

    after_env.each do |key, value|
      upper = key.upcase
      if upper == "PATH"
        before_entries = before_by_upper.fetch("PATH", "").split(";").map { |p| p.strip.downcase }.reject(&:empty?)
        after_entries = value.split(";").map(&:strip).reject(&:empty?)
        after_down = after_entries.map(&:downcase)
        # vcvarsall.bat prepends its toolchain directories before the inherited PATH.
        # Keep every prepended entry (even if it also appeared later in the original PATH)
        # so re-promoted directories move ahead of older tools, plus any appended new entries.
        match_idx = if before_entries.empty?
                      nil
                    else
                      (0..(after_down.length - before_entries.length)).find do |i|
                        after_down[i, before_entries.length] == before_entries
                      end
                    end
        raw_additions = if match_idx
                          prefix = after_entries[0...match_idx]
                          suffix = after_entries[(match_idx + before_entries.length)..] || []
                          prefix + suffix.reject { |p| before_entries.include?(p.downcase) }
                        else
                          after_entries.reject { |p| before_entries.include?(p.downcase) }
                        end
        seen = {}
        path_additions = raw_additions.select do |p|
          key_down = p.downcase
          next false if seen[key_down]

          seen[key_down] = true
        end
      elsif before_by_upper[upper] != value
        env_updates[key] = value
      end
    end

    [path_additions, env_updates]
  end

  def format_github_env(env_updates)
    out = +""
    env_updates.sort_by { |k, _| k.upcase }.each do |key, value|
      if value.include?("\n") || value.include?("\r")
        delimiter = "EOF_#{SecureRandom.hex(8)}"
        out << "#{key}<<#{delimiter}\n#{value}\n#{delimiter}\n"
      else
        out << "#{key}=#{value}\n"
      end
    end
    out
  end

  def find_cl_in_path(path_value, path_separator: ";")
    path_value.to_s.split(path_separator).map(&:strip).reject(&:empty?).each do |dir|
      candidate = File.join(dir, "cl.exe")
      return candidate if File.file?(candidate)
    end
    nil
  end

  def capture_vcvars_env(vcvarsall, arch)
    raise Error, "unsupported MSVC arch #{arch.inspect}" unless SUPPORTED_ARCHES.include?(arch)
    raise Error, "vcvarsall.bat does not exist: #{vcvarsall}" unless File.file?(vcvarsall)

    # cmd.exe /d /s /c with an outer pair of quotes handles paths containing spaces.
    cmd = "cmd.exe /d /s /c \"\"#{vcvarsall}\" #{arch} && echo #{SENTINEL} && set\""
    out, err, status = Open3.capture3(cmd)
    unless status.success?
      raise Error, "vcvarsall.bat #{arch} failed (exit #{status.exitstatus}): #{(out + err).strip}"
    end

    parse_set_output(out)
  end

  def export_to_github!(path_additions, env_updates, github_path: ENV["GITHUB_PATH"], github_env: ENV["GITHUB_ENV"])
    if github_path && !github_path.empty? && !path_additions.empty?
      # actions/runner reverses Global.PrependPath when prepending to PATH, so writing
      # entries in reverse order preserves vcvarsall.bat's directory precedence.
      File.open(github_path, "ab") do |f|
        path_additions.reverse_each { |p| f.write("#{p}\n") }
      end
    end

    if github_env && !github_env.empty? && !env_updates.empty?
      File.open(github_env, "ab") do |f|
        f.write(format_github_env(env_updates))
      end
    end
  end

  def run!(arch: nil, vswhere_bin: DEFAULT_VSWHERE)
    arch ||= default_arch
    vcvarsall = find_vcvarsall(vswhere_bin: vswhere_bin)
    puts "Found vcvarsall: #{vcvarsall} (arch=#{arch})"

    after_env = capture_vcvars_env(vcvarsall, arch)
    path_key = after_env.keys.find { |k| k.upcase == "PATH" }
    cl_path = find_cl_in_path(path_key ? after_env[path_key] : "")
    raise Error, "cl.exe not found in PATH after running #{vcvarsall} #{arch}" unless cl_path

    path_additions, env_updates = compute_diff(ENV.to_h, after_env)
    export_to_github!(path_additions, env_updates)

    puts "MSVC cl.exe: #{cl_path}"
    puts "Exported #{path_additions.size} PATH entries and #{env_updates.size} environment variables"
  end

  def self_test!
    assert = lambda do |cond, msg|
      raise Error, "self-test failed: #{msg}" unless cond
    end

    # 1. Arch detection
    assert.call(default_arch(env: { "PROCESSOR_ARCHITECTURE" => "AMD64" }, host_cpu: "x64") == "x64", "detect x64")
    assert.call(default_arch(env: { "PROCESSOR_ARCHITECTURE" => "ARM64" }, host_cpu: "x64") == "arm64", "detect arm64 via env")
    assert.call(default_arch(env: {}, host_cpu: "aarch64") == "arm64", "detect arm64 via host_cpu")

    # 2. Sentinel parsing ignores banner and =C:= drive vars
    sample_output = <<~OUT
      **********************************************************************
      ** Visual Studio 2026 Developer Command Prompt v18.13
      **********************************************************************
      [vcvarsall.bat] Environment initialized for: 'x64'
      #{SENTINEL}
      =C:=C:\\Users\\runner
      INCLUDE=C:\\VS\\include;C:\\SDK\\include
      LIB=C:\\VS\\lib\\x64
      Path=C:\\VS\\bin\\Hostx64\\x64;C:\\Windows\\System32
      UNCHANGED=same
    OUT
    parsed = parse_set_output(sample_output)
    assert.call(parsed["INCLUDE"] == 'C:\VS\include;C:\SDK\include', "parsed INCLUDE")
    assert.call(!parsed.key?("=C:"), "ignored drive-cwd =C: entry")

    # Missing sentinel fails
    raised = false
    begin
      parse_set_output("INCLUDE=foo\n")
    rescue Error
      raised = true
    end
    assert.call(raised, "reject output missing sentinel")

    # 3. Diff computation handles case-insensitive Windows keys, PATH dedupe, and re-promoted entries
    before = { "PATH" => 'C:\Windows\System32', "UNCHANGED" => "same" }
    path_adds, env_updates = compute_diff(before, parsed)
    assert.call(path_adds == ['C:\VS\bin\Hostx64\x64'], "only new PATH entry exported: #{path_adds.inspect}")
    assert.call(env_updates.keys.sort == %w[INCLUDE LIB], "only changed env vars exported: #{env_updates.keys.inspect}")

    promoted_before = { "PATH" => 'C:\OldVS\bin;C:\NewVS\bin;C:\Windows\System32' }
    promoted_after = { "Path" => 'C:\NewVS\bin;C:\SDK\bin;C:\OldVS\bin;C:\NewVS\bin;C:\Windows\System32' }
    promoted_adds, = compute_diff(promoted_before, promoted_after)
    assert.call(promoted_adds == ['C:\NewVS\bin', 'C:\SDK\bin'],
                "re-promoted PATH entry preserved in prefix order: #{promoted_adds.inspect}")

    # 4. GITHUB_PATH and GITHUB_ENV file export (including multiline escaping)
    Dir.mktmpdir("msvc-env-test-") do |tmp|
      gh_path = File.join(tmp, "github_path")
      gh_env = File.join(tmp, "github_env")
      ordered_paths = ['C:\VS\bin\Hostx64\x64', 'C:\SDK\bin\x64']
      export_to_github!(ordered_paths, env_updates.merge("MULTI" => "a\nb"), github_path: gh_path, github_env: gh_env)
      assert.call(File.binread(gh_path) == "C:\\SDK\\bin\\x64\nC:\\VS\\bin\\Hostx64\\x64\n",
                  "GITHUB_PATH written in reverse order with LF so runner prepend preserves precedence")
      env_text = File.binread(gh_env)
      assert.call(env_text.include?("INCLUDE=C:\\VS\\include;C:\\SDK\\include\n"), "GITHUB_ENV has INCLUDE")
      assert.call(env_text.match?(/\AMULTI<<EOF_[0-9a-f]+\na\nb\nEOF_[0-9a-f]+\n/m) || env_text.include?("MULTI<<EOF_"),
                  "GITHUB_ENV uses heredoc delimiter for multiline values")

      # 5. cl.exe lookup
      bin_dir = File.join(tmp, "vsbin")
      FileUtils.mkdir_p(bin_dir)
      cl_file = File.join(bin_dir, "cl.exe")
      File.write(cl_file, "")
      assert.call(find_cl_in_path("#{bin_dir};#{tmp}") == cl_file, "finds cl.exe in PATH")
      assert.call(find_cl_in_path(tmp).nil?, "returns nil when cl.exe absent")
    end

    puts "msvc-env.rb self-test: OK"
  end
end

if $PROGRAM_NAME == __FILE__
  options = { arch: nil, self_test: false }
  OptionParser.new do |opts|
    opts.banner = "Usage: #{$PROGRAM_NAME} [--arch x64|arm64] [--self-test]"
    opts.on("--arch ARCH", "Target MSVC architecture (default: auto-detect x64/arm64)") { |v| options[:arch] = v }
    opts.on("--self-test", "Run built-in fixture checks") { options[:self_test] = true }
  end.parse!

  begin
    if options[:self_test]
      MsvcEnv.self_test!
    else
      MsvcEnv.run!(arch: options[:arch])
    end
  rescue MsvcEnv::Error => e
    warn "error: #{e.message}"
    exit 1
  end
end
