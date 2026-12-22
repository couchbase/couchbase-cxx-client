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

# Packages trimmed, self-contained per-suite `.tar.zst` archives from a CMake
# test build tree and verifies every archive before upload.
#
# Each archive bundles:
#   - `libcouchbase_cxx_client.so.<SOVERSION>` (symlink) and `.so.<VERSION>`
#   - `DartConfiguration.tcl` (required by `ctest --test-action memcheck`)
#   - all `CTestTestfile.cmake`, `*_include*.cmake`, and `*_tests*.cmake` files
#     across the build tree so `subdirs()` traversal stays valid, no
#     `*_NOT_BUILT` placeholder fires, and global 1-based CTest indices stay
#     identical for Valgrind `-I start,,stride` sharding
#   - the exact test executables reported by `ctest --show-only=json-v1` for
#     the suite's requested labels
#
# Before returning, the script moves the original build directory aside so
# absolute paths embedded in `*_include*.cmake` cannot silently read from the
# untrimmed tree, extracts each archive into a clean build directory at the
# original path, and verifies CTest count parity, executable bits, and `ldd`
# resolution.
#
#   bin/package-test-artifacts.rb \
#     --build-dir ./cmake-build-tests \
#     --out-dir ./.artifacts \
#     --suite build-unit-cng.tar.zst=unit,cng \
#     --suite build-cng.tar.zst=cng \
#     --suite build-integration.tar.zst=integration \
#     --suite build-transaction.tar.zst=transaction
#   bin/package-test-artifacts.rb --self-test

require "fileutils"
require "find"
require "json"
require "open3"
require "optparse"
require "set"
require "tempfile"
require "tmpdir"

module PackageTestArtifacts
  class Error < StandardError; end

  KNOWN_LABELS = %w[unit integration transaction cng].freeze

  CTEST_METADATA_PATTERN = /\A(?:CTestTestfile\.cmake|DartConfiguration\.tcl|.+_(?:include|tests)(?:-[0-9a-f]+|_[^\/]+)?\.cmake)\z/.freeze
  CLIENT_SO_VERSIONED_PATTERN = /\Alibcouchbase_cxx_client\.so\.\d+/.freeze
  ANY_SO_PATTERN = /\.so(?:\.\d+)*\z/.freeze
  SKIP_WALK_DIRS = /\A(?:CMakeFiles|.*-src|.*-subbuild)\z/.freeze

  SuiteSpec = Struct.new(:archive_name, :labels)
  DiscoveryResult = Struct.new(:counts_by_label, :executables_by_label)

  module_function

  def parse_suite_spec(raw)
    name, labels_str = raw.split("=", 2)
    raise Error, "invalid --suite #{raw.inspect}: expected ARCHIVE=LABEL[,LABEL...]" if name.nil? || name.empty? || labels_str.nil? || labels_str.empty?
    raise Error, "invalid archive name #{name.inspect}: must be a basename without '/'" if name.include?("/")

    labels = labels_str.split(",").map(&:strip).reject(&:empty?).uniq
    raise Error, "suite #{name.inspect} specifies no labels" if labels.empty?

    unknown = labels - KNOWN_LABELS
    raise Error, "suite #{name.inspect} contains unknown label(s): #{unknown.join(', ')}" unless unknown.empty?

    SuiteSpec.new(name, labels)
  end

  def query_ctest_json(build_dir, label_regex: nil, ctest_bin: "ctest")
    cmd = [ctest_bin, "--test-dir", build_dir, "--show-only=json-v1"]
    cmd += ["--label-regex", label_regex] if label_regex
    out, err, status = Open3.capture3(*cmd)
    raise Error, "#{cmd.join(' ')} failed (exit #{status.exitstatus}): #{err.strip}" unless status.success?

    JSON.parse(out)
  rescue JSON::ParserError => e
    raise Error, "failed to parse ctest JSON output: #{e.message}"
  end

  def parse_ctest_discovery(json, build_dir)
    tests = json["tests"]
    raise Error, "ctest JSON missing 'tests' array" unless tests.is_a?(Array)
    raise Error, "ctest reported zero tests in #{build_dir}" if tests.empty?

    prefix = "#{build_dir}/"
    counts = Hash.new(0)
    executables = Hash.new { |h, k| h[k] = Set.new }

    tests.each do |entry|
      name = entry["name"].to_s
      raise Error, "unbuilt test placeholder registered: #{name}" if name.end_with?("_NOT_BUILT")

      props = entry["properties"] || []
      labels_prop = props.find { |p| p.is_a?(Hash) && p["name"] == "LABELS" }
      labels = labels_prop ? Array(labels_prop["value"]).map(&:to_s) : []
      raise Error, "test #{name.inspect} has no CTest LABELS" if labels.empty?
      raise Error, "test #{name.inspect} has multiple CTest LABELS: #{labels.join(', ')}" if labels.length != 1

      label = labels[0]
      raise Error, "test #{name.inspect} has unknown CTest label #{label.inspect}" unless KNOWN_LABELS.include?(label)

      command = entry["command"]
      raise Error, "test #{name.inspect} has empty command" unless command.is_a?(Array) && !command.empty?

      exe = File.expand_path(command[0].to_s)
      raise Error, "test #{name.inspect} executable #{exe} is outside build dir #{build_dir}" unless exe.start_with?(prefix)
      raise Error, "test #{name.inspect} executable is missing or not executable: #{exe}" unless File.file?(exe) && File.executable?(exe)

      rel = exe.delete_prefix(prefix)
      executables[label].add(rel)
      counts[label] += 1
    end

    DiscoveryResult.new(counts, executables)
  end

  def collect_shared_runtime_files(build_dir)
    prefix = "#{build_dir}/"
    runtime = Set.new
    versioned_so_files = []
    stray_so_files = []

    Dir.children(build_dir).sort.each do |entry|
      full = File.join(build_dir, entry)
      if entry.match?(CLIENT_SO_VERSIONED_PATTERN) && (File.file?(full) || File.symlink?(full))
        versioned_so_files << entry
        runtime.add(entry)
      end
    end

    raise Error, "no versioned libcouchbase_cxx_client.so.* found in #{build_dir}" if versioned_so_files.empty?
    unless versioned_so_files.any? { |f| File.file?(File.join(build_dir, f)) && !File.symlink?(File.join(build_dir, f)) }
      raise Error, "versioned libcouchbase_cxx_client.so.* entries in #{build_dir} contain no regular file"
    end

    dart_cfg = File.join(build_dir, "DartConfiguration.tcl")
    raise Error, "DartConfiguration.tcl is missing from #{build_dir}" unless File.file?(dart_cfg)

    runtime.add("DartConfiguration.tcl")

    Find.find(build_dir) do |path|
      next if path == build_dir

      base = File.basename(path)
      if File.directory?(path) && !File.symlink?(path)
        Find.prune if base.match?(SKIP_WALK_DIRS)
        next
      end

      rel = path.delete_prefix(prefix)
      if base.match?(ANY_SO_PATTERN)
        unless !rel.include?("/") && base.start_with?("libcouchbase_cxx_client.so")
          stray_so_files << rel
        end
      end

      runtime.add(rel) if base.match?(CTEST_METADATA_PATTERN)
    end

    unless stray_so_files.empty?
      raise Error, "unexpected shared libraries found inside #{build_dir}: #{stray_so_files.sort.join(', ')}"
    end

    raise Error, "CTestTestfile.cmake is missing from #{build_dir}" unless runtime.include?("CTestTestfile.cmake")

    runtime.to_a.sort
  end

  def create_tar_zst(build_dir, rel_paths, archive_path)
    FileUtils.mkdir_p(File.dirname(archive_path))
    Tempfile.create(["artifact-files-", ".txt"]) do |list|
      rel_paths.each { |p| list.puts(p) }
      list.flush

      statuses = Open3.pipeline(
        ["tar", "-C", build_dir, "-T", list.path, "-cf", "-"],
        ["zstd", "-T0", "-3", "-q", "-f", "-o", archive_path]
      )
      statuses.each_with_index do |st, idx|
        tool = idx == 0 ? "tar" : "zstd"
        raise Error, "#{tool} failed while creating #{archive_path} (exit #{st.exitstatus})" unless st.success?
      end
    end
  end

  def extract_tar_zst(archive_path, dest_dir)
    FileUtils.mkdir_p(dest_dir)
    statuses = Open3.pipeline(
      ["zstd", "-d", "-T0", "-q", "-c", archive_path],
      ["tar", "-C", dest_dir, "-xf", "-"]
    )
    statuses.each_with_index do |st, idx|
      tool = idx == 0 ? "zstd" : "tar"
      raise Error, "#{tool} failed while extracting #{archive_path} (exit #{st.exitstatus})" unless st.success?
    end
  end

  def validate_ldd_output(binary_path, ldd_output, build_dir, forbidden_dir: nil)
    missing = []
    bad_paths = []
    deps_prefix = "#{build_dir}/_deps/"
    forbidden_prefix = forbidden_dir ? "#{forbidden_dir}/" : nil

    ldd_output.each_line do |line|
      stripped = line.strip
      if stripped.include?("=> not found")
        missing << stripped
        next
      end

      match = stripped.match(/=>\s+(\S+)/)
      next unless match

      resolved = match[1]
      if resolved.start_with?(deps_prefix) || (forbidden_prefix && resolved.start_with?(forbidden_prefix))
        bad_paths << resolved
      end
    end

    raise Error, "ldd reported missing shared libraries for #{binary_path}: #{missing.join('; ')}" unless missing.empty?
    raise Error, "ldd resolved forbidden build-tree paths for #{binary_path}: #{bad_paths.join(', ')}" unless bad_paths.empty?
  end

  def check_binary_ldd(binary_path, build_dir, forbidden_dir:, ldd_bin: "ldd")
    out, err, status = Open3.capture3(ldd_bin, binary_path)
    unless status.success?
      # Static executables on glibc cause `ldd` to exit 1 with "not a dynamic executable".
      return if (out + err).include?("not a dynamic executable") || (out + err).include?("statically linked")

      raise Error, "#{ldd_bin} #{binary_path} failed (exit #{status.exitstatus}): #{(out + err).strip}"
    end

    validate_ldd_output(binary_path, out, build_dir, forbidden_dir: forbidden_dir)
  end

  def verify_archive(archive_path, spec, build_dir, expected_discovery, forbidden_dir:, ctest_bin: "ctest", ldd_bin: "ldd", run_ldd: true)
    FileUtils.rm_rf(build_dir)
    extract_tar_zst(archive_path, build_dir)

    unless File.file?(File.join(build_dir, "DartConfiguration.tcl"))
      raise Error, "#{spec.archive_name}: DartConfiguration.tcl missing after extraction"
    end

    # Confirm the full CTest metadata table across all suites survived intact with
    # zero _NOT_BUILT placeholders, keeping global -I sharding indices unchanged.
    full_json = query_ctest_json(build_dir, ctest_bin: ctest_bin)
    full_tests = full_json["tests"]
    expected_total = expected_discovery.counts_by_label.values.sum
    unless full_tests.is_a?(Array) && full_tests.length == expected_total
      raise Error, "#{spec.archive_name}: full CTest metadata count mismatch (expected #{expected_total}, got #{full_tests.is_a?(Array) ? full_tests.length : 'nil'})"
    end

    not_built = full_tests.map { |t| t["name"].to_s }.select { |n| n.end_with?("_NOT_BUILT") }
    raise Error, "#{spec.archive_name}: unbuilt placeholder(s) in extracted metadata: #{not_built.join(', ')}" unless not_built.empty?

    checked_binaries = Set.new
    spec.labels.each do |label|
      json = query_ctest_json(build_dir, label_regex: "^#{label}$", ctest_bin: ctest_bin)
      actual = parse_ctest_discovery(json, build_dir)

      expected_count = expected_discovery.counts_by_label[label]
      actual_count = actual.counts_by_label[label]
      unless actual_count == expected_count
        raise Error, "#{spec.archive_name}: label #{label} count mismatch (expected #{expected_count}, got #{actual_count})"
      end

      expected_exes = expected_discovery.executables_by_label[label]
      actual_exes = actual.executables_by_label[label]
      unless actual_exes == expected_exes
        raise Error, "#{spec.archive_name}: label #{label} executable set mismatch"
      end

      actual_exes.each { |rel| checked_binaries.add(File.join(build_dir, rel)) }
    end

    if run_ldd
      Dir.children(build_dir).each do |entry|
        full = File.join(build_dir, entry)
        checked_binaries.add(full) if entry.match?(CLIENT_SO_VERSIONED_PATTERN) && File.file?(full) && !File.symlink?(full)
      end
      checked_binaries.sort.each do |bin_path|
        check_binary_ldd(bin_path, build_dir, forbidden_dir: forbidden_dir, ldd_bin: ldd_bin)
      end
    end
  ensure
    FileUtils.rm_rf(build_dir)
  end

  def package!(build_dir:, out_dir:, suites:, keep_build_dir: false, ctest_bin: "ctest", ldd_bin: "ldd", run_ldd: true)
    raise Error, "at least one --suite is required" if suites.empty?

    build_dir = File.expand_path(build_dir)
    out_dir = File.expand_path(out_dir)
    raise Error, "build directory does not exist: #{build_dir}" unless File.directory?(build_dir)

    archive_names = suites.map(&:archive_name)
    raise Error, "duplicate archive names in --suite" unless archive_names.uniq.length == archive_names.length

    discovery = parse_ctest_discovery(query_ctest_json(build_dir, ctest_bin: ctest_bin), build_dir)
    suites.each do |spec|
      spec.labels.each do |label|
        if discovery.counts_by_label[label] <= 0
          raise Error, "suite #{spec.archive_name} requests label #{label.inspect} which matched 0 tests"
        end
      end
    end

    shared_runtime = collect_shared_runtime_files(build_dir)
    FileUtils.mkdir_p(out_dir)

    produced = []
    suites.each do |spec|
      suite_files = Set.new(shared_runtime)
      spec.labels.each do |label|
        discovery.executables_by_label[label].each { |rel| suite_files.add(rel) }
      end
      archive_path = File.join(out_dir, spec.archive_name)
      create_tar_zst(build_dir, suite_files.to_a.sort, archive_path)
      size_mib = File.size(archive_path) / (1024.0 * 1024.0)
      puts format("packaged %s: %d files, %.1f MiB (labels: %s)",
                  spec.archive_name, suite_files.size, size_mib, spec.labels.join(","))
      produced << [archive_path, spec]
    end

    # Move the original build directory aside so absolute paths in *_include*.cmake
    # cannot silently resolve against the untrimmed tree during verification.
    orig_dir = "#{build_dir}.orig"
    raise Error, "backup path already exists: #{orig_dir}" if File.exist?(orig_dir)

    FileUtils.mv(build_dir, orig_dir)
    verified = false
    begin
      produced.each do |archive_path, spec|
        verify_archive(archive_path, spec, build_dir, discovery,
                       forbidden_dir: orig_dir, ctest_bin: ctest_bin, ldd_bin: ldd_bin, run_ldd: run_ldd)
        puts "verified #{spec.archive_name}"
      end
      verified = true
    ensure
      FileUtils.rm_rf(build_dir)
      if verified && !keep_build_dir
        FileUtils.rm_rf(orig_dir)
      elsif File.exist?(orig_dir)
        FileUtils.mv(orig_dir, build_dir)
      end
    end
  end

  def self_test!
    assert = lambda do |cond, msg|
      raise Error, "self-test failed: #{msg}" unless cond
    end

    assert_raises_error = lambda do |pattern, msg, &blk|
      raised = nil
      begin
        blk.call
      rescue Error => e
        raised = e
      end
      assert.call(!raised.nil?, "#{msg}: expected Error, got none")
      assert.call(raised.message.match?(pattern), "#{msg}: #{raised.message.inspect} did not match #{pattern.inspect}")
    end

    # 1. Suite spec parsing
    spec = parse_suite_spec("build-unit-cng.tar.zst=unit,cng")
    assert.call(spec.archive_name == "build-unit-cng.tar.zst" && spec.labels == %w[unit cng], "parse valid spec")
    assert_raises_error.call(/unknown label/, "reject unknown label") { parse_suite_spec("x.tar.zst=bogus") }
    assert_raises_error.call(/basename/, "reject path separator") { parse_suite_spec("a/b.tar.zst=unit") }

    # 2. ldd output validation
    validate_ldd_output(
      "/w/build/test/t",
      "\tlinux-vdso.so.1 (0x1)\n\tlibcouchbase_cxx_client.so.1.6 => /w/build/libcouchbase_cxx_client.so.1.6 (0x2)\n\tlibc.so.6 => /lib/x86_64-linux-gnu/libc.so.6 (0x3)\n",
      "/w/build",
      forbidden_dir: "/w/build.orig"
    )
    assert_raises_error.call(/missing shared libraries/, "catch not found") do
      validate_ldd_output("/w/build/test/t", "\tlibfoo.so => not found\n", "/w/build")
    end
    assert_raises_error.call(/forbidden build-tree paths/, "catch _deps so") do
      validate_ldd_output("/w/build/test/t", "\tlibgrpc.so => /w/build/_deps/grpc-build/libgrpc.so (0x1)\n", "/w/build")
    end
    assert_raises_error.call(/forbidden build-tree paths/, "catch orig dir escape") do
      validate_ldd_output("/w/build/test/t", "\tlibx.so => /w/build.orig/libx.so (0x1)\n", "/w/build", forbidden_dir: "/w/build.orig")
    end

    # 3. End-to-end packaging and verification on a realistic fixture build tree
    Dir.mktmpdir("package-test-artifacts-") do |tmp|
      build_dir = File.join(tmp, "cmake-build-tests")
      out_dir = File.join(tmp, "out")
      FileUtils.mkdir_p(File.join(build_dir, "test/unit/transactions"))
      FileUtils.mkdir_p(File.join(build_dir, "test/cng"))
      FileUtils.mkdir_p(File.join(build_dir, "CMakeFiles/obj.dir"))
      FileUtils.mkdir_p(File.join(build_dir, "_deps/catch2-build"))
      FileUtils.mkdir_p(File.join(build_dir, "tools"))
      FileUtils.mkdir_p(File.join(build_dir, "examples"))

      # Shared library + symlink chain (unversioned .so must be excluded)
      so_real = File.join(build_dir, "libcouchbase_cxx_client.so.1.6.0")
      File.write(so_real, "ELF-SO")
      File.chmod(0o755, so_real)
      File.symlink("libcouchbase_cxx_client.so.1.6.0", File.join(build_dir, "libcouchbase_cxx_client.so.1.6"))
      File.symlink("libcouchbase_cxx_client.so.1.6", File.join(build_dir, "libcouchbase_cxx_client.so"))

      # Metadata files (framework + Catch2 hash forms + _deps subdirs skeleton + DartConfiguration.tcl)
      File.write(File.join(build_dir, "DartConfiguration.tcl"), "MemoryCheckCommand: /usr/bin/valgrind\n")
      File.write(File.join(build_dir, "CTestTestfile.cmake"), "subdirs(\"test\")\n")
      File.write(File.join(build_dir, "_deps/catch2-build/CTestTestfile.cmake"), "# empty\n")
      File.write(File.join(build_dir, "framework_selftest_include.cmake"), "# fw\n")
      File.write(File.join(build_dir, "framework_selftest_tests.cmake"), "# fw\n")
      File.write(File.join(build_dir, "test/CTestTestfile.cmake"), "# test\n")
      File.write(File.join(build_dir, "test/unit/transactions/CTestTestfile.cmake"), "# unit tx\n")
      File.write(File.join(build_dir, "test/unit/transactions/unit_transactions_async_callbacks_include.cmake"), "# fw\n")
      File.write(File.join(build_dir, "test/unit/transactions/unit_transactions_async_callbacks_tests.cmake"), "# fw\n")
      File.write(File.join(build_dir, "test/test_integration_crud_include-deadbeef.cmake"), "# catch2\n")
      File.write(File.join(build_dir, "test/test_integration_crud_tests-deadbeef.cmake"), "# catch2\n")
      File.write(File.join(build_dir, "test/test_transaction_simple_include-cafebabe.cmake"), "# catch2\n")
      File.write(File.join(build_dir, "test/test_transaction_simple_tests-cafebabe.cmake"), "# catch2\n")

      # Junk files that must be excluded
      File.write(File.join(build_dir, "CMakeFiles/obj.dir/a.cxx.o"), "OBJ")
      File.write(File.join(build_dir, "libcouchbase_cxx_client_static_intermediate.a"), "ARCHIVE")
      File.write(File.join(build_dir, "tools/cbc"), "CBC")
      File.write(File.join(build_dir, "examples/start_using"), "EXAMPLE")
      File.write(File.join(build_dir, "test/benchmark_kv_fake"), "BENCH")

      # Test executables across all 4 labels, including root-level CNG and test/unit/transactions/
      exes = {
        "unit" => "test/unit/transactions/unit_transactions_async_callbacks",
        "cng" => "framework_selftest",
        "integration" => "test/test_integration_crud",
        "transaction" => "test/test_transaction_simple"
      }
      exes.each_value do |rel|
        full = File.join(build_dir, rel)
        File.write(full, "#!/bin/sh\nexit 0\n")
        File.chmod(0o755, full)
      end

      # Mock ctest that verifies required CTest metadata files exist in dir and honors --label-regex
      mock_ctest = File.join(tmp, "mock-ctest")
      File.write(mock_ctest, <<~RUBY)
        #!/usr/bin/env ruby
        require "json"
        dir = ARGV[ARGV.index("--test-dir") + 1]
        regex = ARGV.include?("--label-regex") ? Regexp.new(ARGV[ARGV.index("--label-regex") + 1]) : nil
        %w[CTestTestfile.cmake test/CTestTestfile.cmake _deps/catch2-build/CTestTestfile.cmake test/unit/transactions/CTestTestfile.cmake].each do |rel|
          unless File.file?(File.join(dir, rel))
            warn "missing required \#{rel} in \#{dir}"
            exit 1
          end
        end
        entries = [
          ["unit_transactions.a", "test/unit/transactions/unit_transactions_async_callbacks", "unit",
           "test/unit/transactions/unit_transactions_async_callbacks_include.cmake",
           "test/unit/transactions/unit_transactions_async_callbacks_tests.cmake"],
          ["framework_selftest.a", "framework_selftest", "cng",
           "framework_selftest_include.cmake",
           "framework_selftest_tests.cmake"],
          ["crud.a", "test/test_integration_crud", "integration",
           "test/test_integration_crud_include-deadbeef.cmake",
           "test/test_integration_crud_tests-deadbeef.cmake"],
          ["txn.a", "test/test_transaction_simple", "transaction",
           "test/test_transaction_simple_include-cafebabe.cmake",
           "test/test_transaction_simple_tests-cafebabe.cmake"]
        ]
        all = entries.map do |name, exe, label, inc_file, tests_file|
          if File.file?(File.join(dir, inc_file)) && File.file?(File.join(dir, tests_file))
            { "name" => name, "command" => [File.join(dir, exe)], "properties" => [{ "name" => "LABELS", "value" => [label] }] }
          else
            { "name" => "\#{name.split('.').first}_NOT_BUILT", "command" => ["/usr/bin/cmake", "-E", "false"], "properties" => [{ "name" => "LABELS", "value" => [label] }] }
          end
        end
        selected = regex ? all.select { |t| t["properties"][0]["value"].any? { |l| l.match?(regex) } } : all
        puts JSON.generate({ "tests" => selected })
      RUBY
      File.chmod(0o755, mock_ctest)

      # Negative control: _NOT_BUILT placeholder fails discovery
      assert_raises_error.call(/unbuilt test placeholder/, "reject _NOT_BUILT") do
        parse_ctest_discovery(
          { "tests" => [{ "name" => "foo_NOT_BUILT", "command" => ["#{build_dir}/framework_selftest"],
                          "properties" => [{ "name" => "LABELS", "value" => ["cng"] }] }] },
          build_dir
        )
      end

      # Negative control: stray .so under _deps/ fails runtime collection
      stray_so = File.join(build_dir, "_deps/catch2-build/libstray.so.1")
      File.write(stray_so, "SO")
      assert_raises_error.call(/unexpected shared libraries/, "reject stray _deps .so") do
        collect_shared_runtime_files(build_dir)
      end
      File.delete(stray_so)

      # Positive run: package all 4 archives and verify
      package!(
        build_dir: build_dir,
        out_dir: out_dir,
        suites: [
          parse_suite_spec("build-unit-cng.tar.zst=unit,cng"),
          parse_suite_spec("build-cng.tar.zst=cng"),
          parse_suite_spec("build-integration.tar.zst=integration"),
          parse_suite_spec("build-transaction.tar.zst=transaction")
        ],
        keep_build_dir: false,
        ctest_bin: mock_ctest,
        run_ldd: false
      )

      assert.call(!File.exist?(build_dir) && !File.exist?("#{build_dir}.orig"), "cleaned up build dirs")

      # Inspect extracted build-integration.tar.zst contents
      check_dir = File.join(tmp, "inspect")
      extract_tar_zst(File.join(out_dir, "build-integration.tar.zst"), check_dir)
      assert.call(File.symlink?(File.join(check_dir, "libcouchbase_cxx_client.so.1.6")), "preserved .so.1.6 symlink")
      assert.call(!File.exist?(File.join(check_dir, "libcouchbase_cxx_client.so")), "omitted unversioned .so")
      assert.call(File.file?(File.join(check_dir, "DartConfiguration.tcl")), "kept DartConfiguration.tcl")
      assert.call(File.file?(File.join(check_dir, "test/test_integration_crud_include-deadbeef.cmake")), "kept Catch2 include")
      assert.call(File.executable?(File.join(check_dir, "test/test_integration_crud")), "preserved +x on integration exe")
      assert.call(!File.exist?(File.join(check_dir, "test/unit/transactions/unit_transactions_async_callbacks")), "excluded unit exe")
      assert.call(!File.exist?(File.join(check_dir, "framework_selftest")), "excluded cng exe")
      assert.call(!File.exist?(File.join(check_dir, "test/benchmark_kv_fake")), "excluded benchmark exe")
      assert.call(!File.exist?(File.join(check_dir, "tools/cbc")), "excluded tools")
      assert.call(!File.exist?(File.join(check_dir, "examples/start_using")), "excluded examples")
      assert.call(!File.exist?(File.join(check_dir, "CMakeFiles")), "excluded CMakeFiles")
      assert.call(!File.exist?(File.join(check_dir, "libcouchbase_cxx_client_static_intermediate.a")), "excluded .a")

      # Negative control: archive missing a *_tests*.cmake file must fail verify_archive
      broken_dir = File.join(tmp, "broken-src")
      extract_tar_zst(File.join(out_dir, "build-integration.tar.zst"), broken_dir)
      File.delete(File.join(broken_dir, "framework_selftest_tests.cmake"))
      broken_archive = File.join(tmp, "broken.tar.zst")
      broken_files = Dir.glob("**/*", File::FNM_DOTMATCH, base: broken_dir).reject do |p|
        base = File.basename(p)
        base == "." || base == ".." || File.directory?(File.join(broken_dir, p))
      end
      create_tar_zst(broken_dir, broken_files.sort, broken_archive)
      expected_disc = DiscoveryResult.new(
        { "unit" => 1, "cng" => 1, "integration" => 1, "transaction" => 1 },
        { "integration" => Set.new(["test/test_integration_crud"]) }
      )
      assert_raises_error.call(/unbuilt placeholder/, "reject archive missing CTest metadata") do
        verify_archive(broken_archive, parse_suite_spec("broken.tar.zst=integration"),
                       File.join(tmp, "broken-verify"), expected_disc,
                       forbidden_dir: nil, ctest_bin: mock_ctest, run_ldd: false)
      end
    end

    puts "package-test-artifacts.rb self-test: OK"
  end
end

if $PROGRAM_NAME == __FILE__
  options = {
    build_dir: nil,
    out_dir: nil,
    suites: [],
    keep_build_dir: false,
    self_test: false
  }

  OptionParser.new do |opts|
    opts.banner = "Usage: #{$PROGRAM_NAME} --build-dir DIR --out-dir DIR --suite ARCHIVE=LABELS..."
    opts.on("--build-dir DIR", "CMake build directory to package") { |v| options[:build_dir] = v }
    opts.on("--out-dir DIR", "Output directory for .tar.zst archives") { |v| options[:out_dir] = v }
    opts.on("--suite SPEC", "Archive spec ARCHIVE=LABEL[,LABEL...] (repeatable)") do |v|
      options[:suites] << PackageTestArtifacts.parse_suite_spec(v)
    end
    opts.on("--keep-build-dir", "Restore the original build directory after verification") do
      options[:keep_build_dir] = true
    end
    opts.on("--self-test", "Run built-in fixture checks") { options[:self_test] = true }
  end.parse!

  begin
    if options[:self_test]
      PackageTestArtifacts.self_test!
    else
      raise PackageTestArtifacts::Error, "--build-dir and --out-dir are required" unless options[:build_dir] && options[:out_dir]

      PackageTestArtifacts.package!(
        build_dir: options[:build_dir],
        out_dir: options[:out_dir],
        suites: options[:suites],
        keep_build_dir: options[:keep_build_dir]
      )
    end
  rescue PackageTestArtifacts::Error => e
    warn "error: #{e.message}"
    exit 1
  end
end
