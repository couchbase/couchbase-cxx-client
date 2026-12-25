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

# Provisions a Docker Couchbase cluster via cbdinocluster for GitHub Actions.
#
#   SERVER_VERSION=8.0.4 SUITE=integration ruby .github/actions/create-cluster/create.rb
#   ruby .github/actions/create-cluster/create.rb --self-test
#
# Environment:
#   SERVER_VERSION              Required Couchbase Server version (e.g. 8.0.4)
#   SUITE                       Required test suite name (integration, transaction, perf)
#   CBDINOCLUSTER_VERSION       Release tag to install (default: v0.0.134)
#   CBDINOCLUSTER_BIN           Pre-installed cbdinocluster path (skips download)
#   CB_CLUSTER_MAX_ATTEMPTS     Max allocation attempts (default: 3)
#   CB_CLUSTER_ATTEMPT_TIMEOUT  Per-attempt allocation timeout in seconds (default: 300)
#   CB_CLUSTER_TOTAL_BUDGET     Total monotonic budget in seconds (default: 1050)
#   CB_CLUSTER_RETRY_DELAY      Initial backoff delay in seconds (default: 5)

require "fileutils"
require "json"
require "open3"
require "rbconfig"
require "shellwords"
require "tmpdir"
require "yaml"

# v0.0.131 is the floor: earlier releases can lose a node to an unsynchronised append during
# docker deployment, and `cbdinocluster ip` can then return that unprovisioned container.
# create-cng-cluster pins the same release; bump both together.
CBDINOCLUSTER_VERSION = "v0.0.134"
RELEASE_BASE_URL = "https://github.com/couchbaselabs/cbdinocluster/releases/download"
UUID_RE = /\A[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\z/i
POST_ALLOC_RESERVE = 60
MIN_ATTEMPT_BUDGET = 30
CLEANUP_TIMEOUT = 30
KILL_GRACE = 3

Result = Struct.new(:stdout, :exit_code, :timed_out)

def windows_native?(host_os = RbConfig::CONFIG["host_os"])
  host_os.to_s.downcase.match?(/mingw|mswin|bccwin|wince/)
end

def executable_ext(host_os = RbConfig::CONFIG["host_os"])
  host_os.to_s.downcase.match?(/mingw|mswin|cygwin|msys|bccwin|wince/) ? ".exe" : ""
end

def release_url(version, host_os: RbConfig::CONFIG["host_os"], host_cpu: RbConfig::CONFIG["host_cpu"])
  os = case host_os.to_s.downcase
       when /linux/ then "linux"
       when /darwin/ then "darwin"
       when /mingw|mswin|cygwin|msys|bccwin|wince/ then "windows"
       else raise ArgumentError, "unsupported OS '#{host_os}'"
       end
  arch = case host_cpu.to_s.downcase
         when /\A(x86_64|x64|amd64)\z/ then "amd64"
         when /\A(aarch64|arm64|arm64e)\z/ then "arm64"
         else raise ArgumentError, "unsupported CPU architecture '#{host_cpu}'"
         end
  "#{RELEASE_BASE_URL}/#{version}/cbdinocluster-#{os}-#{arch}#{executable_ext(host_os)}"
end

def env_int(name, default, min: 0)
  raw = ENV[name]
  return default if raw.nil? || raw.empty?
  abort("#{name} must be an integer >= #{min}, got '#{raw}'") unless raw.match?(/\A\d+\z/) && raw.to_i >= min

  raw.to_i
end

def max_attempts
  env_int("CB_CLUSTER_MAX_ATTEMPTS", 3, min: 1)
end

def attempt_timeout
  env_int("CB_CLUSTER_ATTEMPT_TIMEOUT", 300, min: 1)
end

def total_budget
  env_int("CB_CLUSTER_TOTAL_BUDGET", 1050, min: 1)
end

def retry_delay
  env_int("CB_CLUSTER_RETRY_DELAY", 5, min: 0)
end

def monotonic
  Process.clock_gettime(Process::CLOCK_MONOTONIC)
end

def gha?
  !ENV["GITHUB_ACTIONS"].to_s.empty?
end

def escape_gha(text)
  text.to_s.gsub("%", "%25").gsub("\r", "%0D").gsub("\n", "%0A")
end

def trace(cmd)
  puts "+ #{Shellwords.join(cmd.map(&:to_s))}"
end

# Prints TITLE, and on GitHub Actions folds whatever the block prints into a group under it.
# Groups do not nest, so a block must not open another.
def folded(title)
  opened = false
  puts gha? ? "::group::#{escape_gha(title)}" : "==> #{title}"
  opened = true
  yield
ensure
  puts "::endgroup::" if opened && gha?
end

def note_failure(message)
  puts gha? ? "::warning::#{escape_gha(message)}" : "warning: #{message}"
end

def note_error(message)
  puts gha? ? "::error::#{escape_gha(message)}" : "error: #{message}"
end

def fail_run(message)
  note_error(message)
  exit 1
end

def write_atomic(dest, mode: nil)
  dir = File.dirname(dest)
  FileUtils.mkdir_p(dir)
  tmp = File.join(dir, ".#{File.basename(dest)}.#{Process.pid}.tmp")
  begin
    yield tmp
    File.chmod(mode, tmp) if mode
    File.rename(tmp, dest)
  ensure
    begin
      File.unlink(tmp)
    rescue Errno::ENOENT
      nil
    end
  end
end

def terminate_group(pid, grace: KILL_GRACE)
  if windows_native?
    unless system("taskkill", "/F", "/T", "/PID", pid.to_s, out: File::NULL, err: File::NULL)
      Process.kill("KILL", pid)
    end
    return nil
  end

  status = nil
  Process.kill("-TERM", pid)
  until_t = monotonic + grace
  while monotonic < until_t
    if status.nil?
      waited = Process.waitpid2(pid, Process::WNOHANG)
      status = waited[1] if waited
    end
    begin
      Process.kill(0, -pid)
    rescue Errno::ESRCH
      return status
    rescue Errno::EPERM
      nil
    end
    sleep 0.05
  end
  Process.kill("-KILL", pid)
  status
rescue Errno::ESRCH, Errno::EPERM, Errno::EINVAL, Errno::ECHILD
  status
end

# Spawns CMD in its own process group so timeouts and signals terminate descendants.
# Child stderr streams directly to $stdout unless QUIET is set; stdout is piped only when captured.
def run_cmd(cmd, timeout:, capture_stdout: false, quiet: false, trace_cmd: true)
  trace(cmd) if trace_cmd && !quiet
  r_out, w_out = capture_stdout ? IO.pipe : [nil, nil]
  opts = { in: File::NULL }
  opts[windows_native? ? :new_pgroup : :pgroup] = true
  opts[:out] = w_out if w_out
  opts[:err] = File::NULL if quiet

  pid = Process.spawn(*cmd.map(&:to_s), opts)
  w_out&.close
  w_out = nil

  out_thr = r_out ? Thread.new { begin; r_out.read; rescue IOError, SystemCallError; ""; end } : nil
  deadline = monotonic + timeout
  status = nil
  timed_out = false

  begin
    loop do
      waited = Process.waitpid2(pid, Process::WNOHANG)
      if waited
        status = waited[1]
        break
      end

      if monotonic >= deadline
        timed_out = true
        status = terminate_group(pid) || Process.waitpid2(pid)[1]
        # Ensure the next log line or ::endgroup:: starts at column 0 if the child died mid-line.
        puts "" unless quiet
        break
      end

      sleep 0.02
    end
  ensure
    w_out&.close unless w_out.nil? || w_out.closed?
    if status.nil? && pid
      reaped = terminate_group(pid, grace: 1)
      unless reaped
        begin
          Process.waitpid2(pid)
        rescue Errno::ECHILD
          nil
        end
      end
      puts "" unless quiet
    end
    if out_thr && !out_thr.join(2)
      r_out&.close unless r_out.nil? || r_out.closed?
      out_thr.join(2)
    end
    r_out&.close unless r_out.nil? || r_out.closed?
  end

  stdout = out_thr && !out_thr.alive? ? out_thr.value.to_s : ""
  code = status.exitstatus || (status.termsig ? 128 + status.termsig : 1)
  Result.new(stdout, code, timed_out)
rescue Errno::ENOENT, Errno::EACCES => e
  Result.new("", 127, false).tap { note_error("cannot execute #{cmd.first}: #{e.message}") unless quiet }
end

def last_line(text)
  text.to_s.lines.map(&:strip).reject(&:empty?).last
end

def definition_yaml(version)
  YAML.dump(
    "nodes" => [
      { "count" => 1, "version" => version, "services" => %w[kv n1ql index] },
      { "count" => 1, "version" => version, "services" => %w[kv fts] },
      { "count" => 1, "version" => version, "services" => %w[kv cbas eventing] },
    ],
    "docker" => { "kv-memory" => 2048, "fts-memory" => 2048 },
    "expiry" => "4h"
  )
end

def add_to_path(dir)
  dir = dir.tr("/", "\\") if windows_native?
  entries = ENV.fetch("PATH", "").split(File::PATH_SEPARATOR)
  ENV["PATH"] = "#{dir}#{File::PATH_SEPARATOR}#{ENV.fetch('PATH', '')}" unless entries.include?(dir)
  gh_path = ENV["GITHUB_PATH"].to_s
  File.open(gh_path, "a") { |f| f.puts(dir) } unless gh_path.empty?
end

def install_cbdinocluster(deadline)
  override = ENV["CBDINOCLUSTER_BIN"].to_s.strip
  unless override.empty?
    fail_run("CBDINOCLUSTER_BIN is not executable: #{override}") unless File.executable?(override)
    add_to_path(File.dirname(File.expand_path(override))) if File.basename(override, ".*").downcase == "cbdinocluster"
    return override
  end

  version = ENV.fetch("CBDINOCLUSTER_VERSION", CBDINOCLUSTER_VERSION).to_s.strip
  unless version.match?(/\Av\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?\z/)
    fail_run("CBDINOCLUSTER_VERSION must be a release tag like v0.0.134, got '#{version}'")
  end

  url = begin
    release_url(version)
  rescue ArgumentError => e
    fail_run(e.message)
  end

  home = ENV["HOME"].to_s.strip
  bin_dir = File.join(File.expand_path(home.empty? ? Dir.home : home), "bin")
  dest = File.join(bin_dir, "cbdinocluster#{executable_ext}")

  folded("Install cbdinocluster #{version}") do
    timeout = [195, (deadline - monotonic - POST_ALLOC_RESERVE).floor].min
    fail_run("time budget exhausted before downloading cbdinocluster") if timeout < 20
    write_atomic(dest, mode: 0o755) do |tmp|
      cmd = %w[curl -fsSL --retry 5 --retry-max-time 120 --retry-all-errors
               --connect-timeout 15 --max-time 60 -o] + [tmp, url]
      res = run_cmd(cmd, timeout: timeout)
      fail_run("failed to download cbdinocluster #{version} (exit #{res.exit_code})") if res.timed_out || res.exit_code != 0
    end
    add_to_path(bin_dir)
  end

  dest
end

# Returns IDs of all clusters currently known to cbdinocluster.
# `cbdinocluster --json list` prints literal `null` when zero clusters exist.
def list_cluster_ids(bin)
  res = run_cmd([bin, "--json", "list"], timeout: 20, capture_stdout: true, quiet: true)
  return [] if res.timed_out || res.exit_code != 0 || res.stdout.strip.empty?

  parsed = JSON.parse(res.stdout)
  return [] unless parsed.is_a?(Array)

  parsed.map { |c| c.is_a?(Hash) ? c["id"].to_s : nil }.reject { |id| id.nil? || id.empty? }
rescue JSON::ParserError
  []
end

def remove_clusters(bin, ids, title:)
  targets = ids.compact.reject(&:empty?).uniq
  return if targets.empty?

  folded(title) do
    3.times do |pass|
      targets.each { |id| run_cmd([bin, "-v", "rm", id], timeout: CLEANUP_TIMEOUT) }
      remaining = list_cluster_ids(bin) & targets
      return if remaining.empty?

      targets = remaining
      sleep 1 if pass < 2
    end
    note_failure("cluster(s) remained after cleanup: #{targets.join(', ')}")
  end
end

def cleanup_new_clusters(bin, before_ids, title:, extra_id: nil)
  orphans = (list_cluster_ids(bin) - before_ids)
  orphans << extra_id if extra_id && !extra_id.empty?
  remove_clusters(bin, orphans.uniq, title: title)
end

def preflight(bin, def_file)
  folded("Pre-flight checks") do
    docker_res = run_cmd(%w[docker info --format {{.ServerVersion}}], timeout: 30)
    fail_run("Docker daemon unreachable (exit #{docker_res.exit_code})") if docker_res.timed_out || docker_res.exit_code != 0

    init_res = run_cmd([bin, "-v", "init", "--auto"], timeout: 60)
    fail_run("cbdinocluster init --auto failed (exit #{init_res.exit_code})") if init_res.timed_out || init_res.exit_code != 0

    dry_res = run_cmd([bin, "-v", "alloc", "--dry-run", "--deployer", "docker", "--def-file", def_file], timeout: 30)
    fail_run("cbdinocluster alloc --dry-run failed (exit #{dry_res.exit_code})") if dry_res.timed_out || dry_res.exit_code != 0
  end
end

def allocate_cluster(bin, def_file, deadline, baseline_ids)
  attempts = max_attempts
  attempts.times do |i|
    attempt = i + 1
    remaining = (deadline - monotonic - POST_ALLOC_RESERVE).floor
    fail_run("allocation budget exhausted before attempt #{attempt}/#{attempts}") if remaining < MIN_ATTEMPT_BUDGET

    per_attempt = [attempt_timeout, remaining].min
    before_ids = list_cluster_ids(bin)
    res = folded("Allocate Couchbase cluster (attempt #{attempt}/#{attempts})") do
      run_cmd([bin, "-v", "alloc", "--deployer", "docker", "--def-file", def_file],
              timeout: per_attempt, capture_stdout: true)
    end

    if !res.timed_out && res.exit_code == 0
      id = last_line(res.stdout)
      return id if id && id.match?(UUID_RE)

      note_failure("cbdinocluster alloc exited 0 with invalid cluster ID: #{id.inspect}")
    end

    cleanup_new_clusters(bin, before_ids, title: "Cleanup failed cluster (attempt #{attempt}/#{attempts})")
    if attempt >= attempts
      reason = res.timed_out ? "timed out after #{per_attempt}s" : "exit #{res.exit_code}"
      fail_run("cbdinocluster alloc failed after #{attempt}/#{attempts} attempts (#{reason})")
    end

    delay = retry_delay.positive? ? [retry_delay * (2**i), 30].min : 0
    if monotonic + delay + MIN_ATTEMPT_BUDGET + POST_ALLOC_RESERVE > deadline
      cleanup_new_clusters(bin, baseline_ids, title: "Cleanup remaining clusters")
      fail_run("allocation budget exhausted after attempt #{attempt}/#{attempts}")
    end

    reason = res.timed_out ? "timed out after #{per_attempt}s" : "exit #{res.exit_code}"
    note_failure("cbdinocluster alloc attempt #{attempt}/#{attempts} failed (#{reason}); retrying in #{delay}s")
    sleep delay if delay.positive?
  end
end

def fetch_line(bin, args, label, deadline)
  timeout = [30, (deadline - monotonic - 15).floor].min
  fail_run("budget exhausted before fetching #{label}") if timeout < 5
  res = run_cmd([bin, "-v", *args], timeout: timeout, capture_stdout: true)
  fail_run("cbdinocluster #{label} failed (exit #{res.exit_code})") if res.timed_out || res.exit_code != 0

  val = last_line(res.stdout)
  fail_run("invalid #{label}: #{val.inspect}") if val.nil? || val.empty? || val.include?("\n") || val.include?("\r")
  val
end

def fetch_ca_pem(bin, id, deadline)
  3.times do |i|
    timeout = [30, (deadline - monotonic - 15).floor].min
    break if timeout < 5

    res = run_cmd([bin, "-v", "certificates", "get-ca", id], timeout: timeout, capture_stdout: true)
    if !res.timed_out && res.exit_code == 0 &&
       res.stdout.include?("-----BEGIN CERTIFICATE-----") &&
       res.stdout.include?("-----END CERTIFICATE-----")
      return res.stdout
    end

    if i < 2
      delay = retry_delay.positive? ? 2 * (i + 1) : 0
      note_failure("certificates get-ca attempt #{i + 1}/3 failed; retrying in #{delay}s")
      sleep delay if delay.positive?
    end
  end
  fail_run("cbdinocluster certificates get-ca failed to return a PEM certificate")
end

# `cbdinocluster --json buckets list` prints literal `null` when zero buckets exist.
def bucket_exists?(bin, id, name)
  res = run_cmd([bin, "--json", "buckets", "list", id], timeout: 20, capture_stdout: true, quiet: true)
  return false if res.timed_out || res.exit_code != 0 || res.stdout.strip.empty?

  parsed = JSON.parse(res.stdout)
  return false unless parsed.is_a?(Array)

  parsed.any? { |b| b.is_a?(Hash) && (b["name"] == name || b["Name"] == name) }
rescue JSON::ParserError
  false
end

def add_bucket(bin, id, name, deadline)
  folded("Add bucket #{name}") do
    3.times do |i|
      timeout = [90, (deadline - monotonic - 15).floor].min
      fail_run("budget exhausted before adding bucket '#{name}'") if timeout < 5

      res = run_cmd([bin, "-v", "buckets", "add", id, name, "--ram-quota-mb", "100"], timeout: timeout)
      return if !res.timed_out && res.exit_code == 0

      if bucket_exists?(bin, id, name)
        puts "Bucket #{name} is already present"
        return
      end

      if i < 2
        delay = retry_delay.positive? ? 2 * (i + 1) : 0
        note_failure("buckets add #{name} attempt #{i + 1}/3 failed; retrying in #{delay}s")
        sleep delay if delay.positive?
      end
    end
    fail_run("failed to add bucket '#{name}' after 3 attempts")
  end
end

def emit_outputs(id, info)
  ws = ENV["GITHUB_WORKSPACE"].to_s.strip
  cert_path = File.join(File.expand_path(ws.empty? ? Dir.pwd : ws), "cluster.crt")
  write_atomic(cert_path) { |tmp| File.binwrite(tmp, info[:ca_pem].gsub("\r\n", "\n")) }

  gh_env = ENV["GITHUB_ENV"].to_s
  File.open(gh_env, "a") { |f| f.puts("CBDC_ID=#{id}") } unless gh_env.empty?

  gh_out = ENV["GITHUB_OUTPUT"].to_s
  return if gh_out.empty?

  File.open(gh_out, "a") do |f|
    f.puts("ip=#{info[:ip]}")
    f.puts("connstr=#{info[:connstr]}")
    f.puts("tls-connstr=#{info[:tls_connstr]}")
    f.puts("id=#{id}")
  end
end

def provision
  version = ENV["SERVER_VERSION"].to_s.strip
  suite = ENV["SUITE"].to_s.strip
  fail_run("SERVER_VERSION must be a non-empty single token, got '#{version}'") if version.empty? || version.match?(/\s/)
  fail_run("SUITE must be a non-empty single token, got '#{suite}'") if suite.empty? || suite.match?(/\s/)

  deadline = monotonic + total_budget
  buckets = suite == "transaction" ? %w[default secBucket] : %w[default]
  bin = nil
  baseline_ids = []
  cluster_id = nil

  %w[INT TERM].each do |sig|
    next unless Signal.list.key?(sig)

    Signal.trap(sig) do
      Signal.trap(sig, "DEFAULT")
      raise SignalException, sig
    end
  end

  begin
    bin = install_cbdinocluster(deadline)
    Dir.mktmpdir("create-cluster-") do |tmp_dir|
      def_file = File.join(tmp_dir, "cluster-def.yaml")
      File.write(def_file, definition_yaml(version))
      preflight(bin, def_file)
      baseline_ids = list_cluster_ids(bin)
      cluster_id = allocate_cluster(bin, def_file, deadline, baseline_ids)
    end

    begin
      info = folded("Fetch cluster connection info and CA certificate") do
        {
          ip: fetch_line(bin, ["ip", cluster_id], "ip", deadline),
          connstr: fetch_line(bin, ["connstr", "--no-tls", cluster_id], "connstr --no-tls", deadline),
          tls_connstr: fetch_line(bin, ["connstr", "--tls", cluster_id], "connstr --tls", deadline),
          ca_pem: fetch_ca_pem(bin, cluster_id, deadline),
        }
      end
      buckets.each { |name| add_bucket(bin, cluster_id, name, deadline) }
      emit_outputs(cluster_id, info)
    rescue SystemExit
      cleanup_new_clusters(bin, baseline_ids, title: "Cleanup cluster after provisioning failure", extra_id: cluster_id)
      raise
    end

    puts "Cluster ready: id=#{cluster_id} ip=#{info[:ip]} connstr=#{info[:connstr]} buckets=#{buckets.join(',')}"
  rescue SignalException => e
    note_error("Interrupted by #{e.signm}; cleaning up partial cluster")
    cleanup_new_clusters(bin, baseline_ids, title: "Cleanup cluster after #{e.signm}", extra_id: cluster_id) if bin
    exit(128 + e.signo)
  end
end

# ---------------------------------------------------------------------------
# Self-test: black-box subprocess verification using stub docker/curl/cbdinocluster.
# ---------------------------------------------------------------------------

def write_stub_exe(bin_dir, name, ruby_body)
  if windows_native?
    rb = File.join(bin_dir, "#{name}.rb")
    cmd = File.join(bin_dir, "#{name}.cmd")
    File.write(rb, ruby_body)
    File.write(cmd, "@echo off\r\n\"#{RbConfig.ruby}\" \"#{rb}\" %*\r\n")
    cmd
  else
    path = File.join(bin_dir, name)
    File.write(path, "#!#{RbConfig.ruby}\n#{ruby_body}")
    File.chmod(0o755, path)
    path
  end
end

def write_stubs(bin_dir, state_file)
  cbdino = write_stub_exe(bin_dir, "cbdinocluster", <<~RUBY)
    require "json"

    state_path = #{state_file.inspect}
    state = JSON.parse(File.read(state_path))
    args = ARGV.dup
    json_mode = false
    while args.first && args.first.start_with?("-")
      flag = args.shift
      json_mode = true if flag == "--json"
    end

    cmd = args.shift
    state["calls"] << [cmd, *args]
    save = -> { File.write(state_path, JSON.generate(state)) }

    case cmd
    when "init"
      save.call
      $stderr.puts "initialized"
    when "alloc"
      def_idx = args.index("--def-file")
      unless def_idx && args[def_idx + 1] && File.readable?(args[def_idx + 1])
        $stderr.puts "missing or unreadable --def-file"
        exit 1
      end
      if args.include?("--dry-run")
        save.call
        if state["dry_run_fail"]
          $stderr.puts "invalid cluster definition"
          exit 1
        end
        exit 0
      end
      step = state["alloc"].shift || { "type" => "ok", "id" => "aaaaaaaa-0000-0000-0000-000000000001" }
      cid = step["id"]
      state["clusters"] << { "id" => cid } if cid && step["register"] != false
      save.call
      case step["type"]
      when "ok"
        $stdout.puts cid
      when "sleep"
        File.write(step["pid_file"], Process.pid.to_s) if step["pid_file"]
        $stderr.print(step["partial"]) if step["partial"]
        $stderr.flush
        sleep(step["seconds"].to_f)
        exit 1
      else
        $stderr.puts(step["stderr"] || "allocation error")
        exit 1
      end
    when "list"
      save.call
      # Match real cbdinocluster: empty slice marshals as JSON null.
      $stdout.puts(state["clusters"].empty? ? "null" : JSON.generate(state["clusters"]))
    when "rm"
      id = args.last
      state["removed"] << id
      state["clusters"].reject! { |c| c["id"] == id } unless state["rm_skip_once"] && state.delete("rm_skip_once")
      save.call
    when "ip"
      save.call
      $stdout.puts "127.0.0.1"
    when "connstr"
      save.call
      $stdout.puts(args.include?("--tls") ? "couchbases://node1,node2,node3" : "couchbase://node1,node2,node3")
    when "certificates"
      step = state["ca"].shift || { "type" => "ok" }
      save.call
      if step["type"] == "ok"
        $stdout.puts "-----BEGIN CERTIFICATE-----\\nSTUB\\n-----END CERTIFICATE-----"
      elsif step["type"] == "truncated"
        $stdout.puts "-----BEGIN CERTIFICATE-----\\nPARTIAL"
      else
        $stderr.puts "get-ca failed"
        exit 1
      end
    when "buckets"
      sub = args.shift
      if sub == "list"
        save.call
        $stdout.puts(state["buckets"].empty? ? "null" : JSON.generate(state["buckets"]))
      elsif sub == "add"
        _id = args.shift
        name = args.shift
        step = (state["bucket_steps"][name] || []).shift || { "type" => "ok" }
        if step["type"] == "ok" || step["create_anyway"]
          state["buckets"] << { "name" => name } unless state["buckets"].any? { |b| b["name"] == name }
        end
        save.call
        if step["type"] != "ok"
          $stderr.puts(step["stderr"] || "bucket error")
          exit 1
        end
      end
    else
      save.call
      exit 2
    end
  RUBY

  write_stub_exe(bin_dir, "docker", <<~RUBY)
    require "json"
    state = JSON.parse(File.read(#{state_file.inspect}))
    if state["docker_down"]
      $stderr.puts "Cannot connect to the Docker daemon"
      exit 1
    end
    puts "27.5.0"
  RUBY

  write_stub_exe(bin_dir, "curl", <<~RUBY)
    require "fileutils"
    require "json"
    state_path = #{state_file.inspect}
    state = JSON.parse(File.read(state_path))
    out = nil
    ARGV.each_with_index { |a, i| out = ARGV[i + 1] if a == "-o" }
    state["curl_url"] = ARGV.last
    File.write(state_path, JSON.generate(state))
    FileUtils.cp(#{cbdino.inspect}, out)
  RUBY

  cbdino
end

def valid_folding?(output)
  depth = 0
  groups = 0
  output.each_line do |line|
    s = line.chomp
    if s.start_with?("::group::")
      depth += 1
      groups += 1
      return false if depth > 1
    elsif s == "::endgroup::"
      depth -= 1
      return false if depth < 0
    elsif s.include?("::group::") || s.include?("::endgroup::")
      return false
    end
  end
  depth == 0 && groups > 0
end

def run_fixture(state_extra = {}, env_extra = {}, pre_cert: nil)
  Dir.mktmpdir("create-cluster-test-") do |dir|
    bin_dir = File.join(dir, "stubs")
    home_dir = File.join(dir, "home")
    ws_dir = File.join(dir, "ws")
    [bin_dir, home_dir, ws_dir].each { |d| Dir.mkdir(d) }
    File.write(File.join(ws_dir, "cluster.crt"), pre_cert) if pre_cert

    state_file = File.join(dir, "state.json")
    base = { "calls" => [], "alloc" => [], "ca" => [], "bucket_steps" => {}, "clusters" => [], "buckets" => [], "removed" => [] }
    File.write(state_file, JSON.generate(base.merge(state_extra)))
    cbdino = write_stubs(bin_dir, state_file)

    gh_env = File.join(dir, "gh_env")
    gh_out = File.join(dir, "gh_out")
    gh_path = File.join(dir, "gh_path")

    env = {
      "PATH" => "#{bin_dir}#{File::PATH_SEPARATOR}#{ENV.fetch('PATH', '')}",
      "HOME" => home_dir,
      "SERVER_VERSION" => "8.0.4",
      "SUITE" => "integration",
      "CBDINOCLUSTER_BIN" => cbdino,
      "GITHUB_ACTIONS" => "true",
      "GITHUB_ENV" => gh_env,
      "GITHUB_OUTPUT" => gh_out,
      "GITHUB_PATH" => gh_path,
      "GITHUB_WORKSPACE" => ws_dir,
      "CB_CLUSTER_RETRY_DELAY" => "0",
    }.merge(env_extra)

    output, status = Open3.capture2e(env, RbConfig.ruby, File.expand_path(__FILE__))
    {
      ok: status.success?,
      code: status.exitstatus,
      output: output,
      state: JSON.parse(File.read(state_file)),
      gh_env: File.exist?(gh_env) ? File.read(gh_env) : "",
      gh_out: File.exist?(gh_out) ? File.read(gh_out) : "",
      gh_path: File.exist?(gh_path) ? File.read(gh_path) : "",
      bin_exe: File.executable?(File.join(home_dir, "bin", "cbdinocluster#{executable_ext}")),
      cert: File.exist?(File.join(ws_dir, "cluster.crt")) ? File.read(File.join(ws_dir, "cluster.crt")) : nil,
    }
  end
end

def self_test
  failures = []
  check = ->(name, cond) { failures << name unless cond }

  # 0. Platform URL resolution across Linux, macOS (including universal Ruby), and Windows.
  [
    ["linux-gnu", "x86_64", "cbdinocluster-linux-amd64"],
    ["linux-gnu", "aarch64", "cbdinocluster-linux-arm64"],
    ["darwin23", "x86_64", "cbdinocluster-darwin-amd64"],
    ["darwin26", "aarch64", "cbdinocluster-darwin-arm64"],
    ["darwin27", "arm64", "cbdinocluster-darwin-arm64"],
    ["mingw-ucrt", "x64", "cbdinocluster-windows-amd64.exe"],
    ["mingw32", "x86_64", "cbdinocluster-windows-amd64.exe"],
    ["mingw-ucrt", "aarch64", "cbdinocluster-windows-arm64.exe"],
    ["mswin64", "arm64", "cbdinocluster-windows-arm64.exe"],
    ["msys", "x86_64", "cbdinocluster-windows-amd64.exe"],
    ["cygwin", "aarch64", "cbdinocluster-windows-arm64.exe"],
  ].each do |os, cpu, asset|
    expected = "#{RELEASE_BASE_URL}/v0.0.134/#{asset}"
    check.call("release_url(#{os}, #{cpu}) -> #{asset}",
               release_url("v0.0.134", host_os: os, host_cpu: cpu) == expected)
  end
  [
    ["freebsd14", "x86_64"],
    ["linux-gnu", "s390x"],
  ].each do |os, cpu|
    rejected = begin
      release_url("v0.0.134", host_os: os, host_cpu: cpu)
      false
    rescue ArgumentError
      true
    end
    check.call("release_url rejects unsupported #{os}/#{cpu}", rejected)
  end

  # 1. Pre-flight fast-fail: invalid env, unreachable Docker, failed --dry-run.
  r = run_fixture({}, { "SERVER_VERSION" => "" })
  check.call("empty SERVER_VERSION fails with no calls", !r[:ok] && r[:state]["calls"].empty?)

  r = run_fixture({ "docker_down" => true })
  check.call("unreachable Docker fails before cbdinocluster", !r[:ok] && r[:state]["calls"].empty?)

  r = run_fixture({ "dry_run_fail" => true })
  real_allocs = r[:state]["calls"].count { |c| c.first == "alloc" && !c.include?("--dry-run") }
  check.call("failed alloc --dry-run skips real alloc and prints stderr",
             !r[:ok] && real_allocs == 0 && r[:output].include?("invalid cluster definition"))

  # 2. Happy paths: curl install (POSIX) + atomic cert overwrite + integration vs transaction buckets.
  install_env = windows_native? ? {} : { "CBDINOCLUSTER_BIN" => "" }
  r = run_fixture({ "alloc" => [{ "type" => "ok", "id" => "11111111-1111-1111-1111-111111111111" }] },
                  install_env, pre_cert: "STALE\n")
  install_ok = windows_native? ? true : (r[:bin_exe] && r[:state]["curl_url"] == release_url(CBDINOCLUSTER_VERSION))
  check.call("install + integration happy path succeeds",
             r[:ok] && install_ok && !r[:gh_path].empty? &&
             r[:gh_env] == "CBDC_ID=11111111-1111-1111-1111-111111111111\n" &&
             r[:gh_out].include?("ip=127.0.0.1\n") &&
             r[:gh_out].include?("connstr=couchbase://node1,node2,node3\n") &&
             r[:gh_out].include?("tls-connstr=couchbases://node1,node2,node3\n") &&
             r[:state]["buckets"].map { |b| b["name"] } == ["default"] &&
             !r[:cert].include?("STALE") && r[:cert].include?("END CERTIFICATE") &&
             valid_folding?(r[:output]))

  r = run_fixture({ "alloc" => [{ "type" => "ok", "id" => "22222222-2222-2222-2222-222222222222" }] },
                  { "SUITE" => "transaction" })
  check.call("transaction suite creates default and secBucket",
             r[:ok] && r[:state]["buckets"].map { |b| b["name"] } == %w[default secBucket])

  # 3. Transient alloc failure + delta-only cleanup (preserves pre-existing cluster, retries rm).
  pre_id = "00000000-0000-0000-0000-000000000000"
  fail_id = "aaaaaaaa-0000-0000-0000-000000000001"
  ok_id = "bbbbbbbb-0000-0000-0000-000000000002"
  r = run_fixture(
    {
      "clusters" => [{ "id" => pre_id }],
      "rm_skip_once" => true,
      "alloc" => [
        { "type" => "fail", "id" => fail_id, "stderr" => "novel upstream error message" },
        { "type" => "ok", "id" => ok_id },
      ],
    }
  )
  real_calls = r[:state]["calls"].reject { |c| c.include?("--dry-run") }.map(&:first)
  alloc_idx = real_calls.each_index.select { |i| real_calls[i] == "alloc" }
  rm_idx = real_calls.index("rm")
  check.call("transient failure cleans up only new cluster before retry and recovers",
             r[:ok] && alloc_idx.size == 2 && rm_idx && rm_idx > alloc_idx[0] && rm_idx < alloc_idx[1] &&
             r[:state]["removed"] == [fail_id, fail_id] &&
             r[:state]["clusters"].map { |c| c["id"] } == [pre_id, ok_id] &&
             r[:gh_env] == "CBDC_ID=#{ok_id}\n" && valid_folding?(r[:output]))

  # 4. Persistent failure exhausts attempts, cleans up, prints stderr, writes no outputs.
  r = run_fixture(
    {
      "alloc" => [
        { "type" => "fail", "id" => "cccccccc-0000-0000-0000-000000000001", "stderr" => "manifest unknown" },
        { "type" => "fail", "id" => "cccccccc-0000-0000-0000-000000000002", "stderr" => "manifest unknown" },
      ],
    },
    { "CB_CLUSTER_MAX_ATTEMPTS" => "2" }
  )
  check.call("persistent failure fails with stderr, full cleanup, and empty outputs",
             !r[:ok] && r[:state]["removed"].size == 2 && r[:state]["clusters"].empty? &&
             r[:output].include?("manifest unknown") && r[:gh_env].empty? && r[:gh_out].empty? &&
             r[:cert].nil? && valid_folding?(r[:output]))

  # 5. Hung alloc killed by per-attempt timeout + partial stderr line does not corrupt ::endgroup::.
  r = run_fixture(
    {
      "alloc" => [
        { "type" => "sleep", "id" => "dddddddd-0000-0000-0000-000000000001", "seconds" => 30, "partial" => "half-line" },
        { "type" => "ok", "id" => "dddddddd-0000-0000-0000-000000000002" },
      ],
    },
    { "CB_CLUSTER_ATTEMPT_TIMEOUT" => "1", "CB_CLUSTER_MAX_ATTEMPTS" => "2" }
  )
  check.call("hung alloc killed on timeout, cleaned up, and recovered",
             r[:ok] && r[:state]["removed"] == ["dddddddd-0000-0000-0000-000000000001"] &&
             r[:gh_env] == "CBDC_ID=dddddddd-0000-0000-0000-000000000002\n" && valid_folding?(r[:output]))

  # 6. Post-alloc resilience: get-ca retry (truncated PEM), buckets add retry + idempotent list, cleanup on failure.
  r = run_fixture(
    {
      "alloc" => [{ "type" => "ok", "id" => "eeeeeeee-0000-0000-0000-000000000001" }],
      "ca" => [{ "type" => "truncated" }, { "type" => "ok" }],
      "bucket_steps" => {
        "default" => [{ "type" => "fail" }, { "type" => "ok" }],
        "secBucket" => [{ "type" => "fail", "create_anyway" => true }],
      },
    },
    { "SUITE" => "transaction" }
  )
  bkt_adds = r[:state]["calls"].select { |c| c[0] == "buckets" && c[1] == "add" }.map { |c| c[3] }
  check.call("post-alloc get-ca retry and bucket retry/idempotency succeed",
             r[:ok] && bkt_adds == %w[default default secBucket] && valid_folding?(r[:output]))

  r = run_fixture(
    {
      "alloc" => [{ "type" => "ok", "id" => "eeeeeeee-0000-0000-0000-000000000002" }],
      "bucket_steps" => { "default" => [{ "type" => "fail" }, { "type" => "fail" }, { "type" => "fail" }] },
    }
  )
  check.call("post-alloc failure removes allocated cluster and writes no cert or outputs",
             !r[:ok] && r[:state]["removed"] == ["eeeeeeee-0000-0000-0000-000000000002"] &&
             r[:cert].nil? && r[:gh_env].empty? && r[:gh_out].empty? && valid_folding?(r[:output]))

  # 7. SIGTERM kills child process group and cleans up new cluster without touching pre-existing ones.
  unless windows_native?
    Dir.mktmpdir("create-cluster-sig-") do |dir|
      bin_dir = File.join(dir, "stubs")
      Dir.mkdir(bin_dir)
      pid_file = File.join(dir, "child.pid")
      state_file = File.join(dir, "state.json")
      sig_id = "ffffffff-0000-0000-0000-000000000001"
      File.write(state_file, JSON.generate(
        "calls" => [], "ca" => [], "bucket_steps" => {}, "buckets" => [], "removed" => [],
        "clusters" => [{ "id" => pre_id }],
        "alloc" => [{ "type" => "sleep", "id" => sig_id, "seconds" => 30, "pid_file" => pid_file }]
      ))
      cbdino = write_stubs(bin_dir, state_file)
      env = {
        "PATH" => "#{bin_dir}#{File::PATH_SEPARATOR}#{ENV.fetch('PATH', '')}",
        "SERVER_VERSION" => "8.0.4", "SUITE" => "integration",
        "CBDINOCLUSTER_BIN" => cbdino, "GITHUB_ACTIONS" => "true", "GITHUB_WORKSPACE" => dir,
        "CB_CLUSTER_RETRY_DELAY" => "0",
      }
      Open3.popen2e(env, RbConfig.ruby, File.expand_path(__FILE__)) do |stdin, io, wait_thr|
        stdin.close
        out = +""
        reader = Thread.new { begin; out << io.read; rescue IOError; nil; end }
        until_t = monotonic + 5
        sleep 0.05 while monotonic < until_t && !File.exist?(pid_file)
        child_pid = File.read(pid_file).to_i
        Process.kill("TERM", wait_thr.pid)
        status = wait_thr.value
        reader.join(5)
        child_dead = begin
          Process.kill(0, child_pid)
          false
        rescue Errno::ESRCH
          true
        end
        final = JSON.parse(File.read(state_file))
        check.call("SIGTERM kills child, cleans up only new cluster, and preserves folding",
                   status.exitstatus == 143 && child_dead && !out.include?("ThreadError") &&
                   final["removed"] == [sig_id] && final["clusters"].map { |c| c["id"] } == [pre_id] &&
                   valid_folding?(out))
      end
    end
  end

  failures.each { |f| warn "self-test failed: #{f}" }
  exit 1 unless failures.empty?
  puts "self-test passed"
end

if $PROGRAM_NAME == __FILE__
  $stdout.sync = true
  if ARGV == ["--self-test"]
    self_test
  else
    $stderr.reopen($stdout)
    provision
  end
end
