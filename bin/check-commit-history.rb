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

# Checks pull-request commit history and commit messages against CONTRIBUTING.md:
#
# * Every commit in <base>..<head>:
#   - no fixup!/squash!/amend!/WIP or review-iteration subjects;
#   - subject and body lines wrapped at 72 columns (URLs, trailers, and
#     single unbreakable tokens exempted);
#   - any non-empty body carries Motivation, Modifications, and Results
#     sections in order with matching dashed underlines.
# * Multi-commit ranges (<base>..<head> with more than one commit):
#   - no ghost files (modified in an intermediate commit, absent from the
#     net <base>..<head> diff);
#   - no excessive intra-PR self-churn (later commits deleting lines
#     introduced by earlier commits in the same range, or gross line churn
#     disproportionate to the net diff).
#
#   bin/check-commit-history.rb --base origin/main          # PR targeting main
#   bin/check-commit-history.rb --base origin/release-X.Y   # PR targeting a maintenance branch
#   bin/check-commit-history.rb --base <sha> --head <sha>
#   bin/check-commit-history.rb --self-test

require "open3"
require "optparse"
require "tmpdir"

Encoding.default_external = Encoding::UTF_8

module CheckCommitHistory
  class Error < StandardError; end

  Finding = Struct.new(:title, :message)

  MAX_LINE_LENGTH = 72
  REQUIRED_SECTIONS = %w[Motivation Modifications Results].freeze

  # Thresholds for multi-commit intra-PR churn. Small glue edits between
  # logical layers stay below these floors.
  SELF_CHURN_MIN_LINES = 5
  SELF_CHURN_MAX_RATIO = 0.15
  GROSS_WASTE_MIN_LINES = 10
  GROSS_TO_NET_MAX_RATIO = 1.35

  FIXUP_SUBJECT = /\A(?:(?:fixup|squash|amend)!|wip\b|(?:address|fix)\s+(?:review|ci|lint|build|typos?)\b)/i
  TRAILER_LINE = /\A[A-Za-z][A-Za-z0-9-]*:\s+\S/
  URL_PATTERN = %r{https?://\S+}

  module_function

  def git(*args, chdir: nil)
    opts = chdir ? { chdir: chdir } : {}
    out, err, status = Open3.capture3("git", *args, **opts)
    raise Error, "git #{args.join(' ')} failed: #{err.strip}" unless status.success?

    out
  end

  def short_sha(sha)
    sha[0, 8]
  end

  def check_commit_message(sha, raw_message)
    findings = []
    label = short_sha(sha)
    lines = raw_message.gsub("\r\n", "\n").lines(chomp: true)
    subject = lines.first.to_s

    if subject.empty?
      findings << Finding.new("Empty commit subject", "#{label}: commit subject is empty")
      return findings
    end

    if subject.length > MAX_LINE_LENGTH
      findings << Finding.new(
        "Commit subject exceeds #{MAX_LINE_LENGTH} columns",
        "#{label}: subject is #{subject.length} columns (limit #{MAX_LINE_LENGTH}): #{subject}"
      )
    end

    if subject.match?(FIXUP_SUBJECT)
      findings << Finding.new(
        "Fixup or iteration commit subject",
        "#{label}: squash intermediate commit before merge: #{subject}"
      )
    end

    body_lines = lines.drop(1)
    if body_lines.any? && !body_lines.first.empty?
      findings << Finding.new(
        "Missing blank line after subject",
        "#{label}: separate commit subject and body with a blank line"
      )
    end

    body_lines.each_with_index do |line, idx|
      lineno = idx + 2
      next if line.length <= MAX_LINE_LENGTH
      next if line.match?(URL_PATTERN)
      next if line.match?(TRAILER_LINE)
      next if line.strip.split(/\s+/).size == 1

      findings << Finding.new(
        "Commit body exceeds #{MAX_LINE_LENGTH} columns",
        "#{label}: line #{lineno} is #{line.length} columns (limit #{MAX_LINE_LENGTH}): #{line}"
      )
    end

    content_lines = body_lines.reject { |l| l.strip.empty? || l.match?(TRAILER_LINE) }
    unless content_lines.empty?
      findings.concat(check_sections(label, body_lines))
    end

    findings
  end

  def check_sections(label, body_lines)
    positions = {}
    body_lines.each_with_index do |line, idx|
      next unless REQUIRED_SECTIONS.include?(line)

      underline = body_lines[idx + 1].to_s
      if underline == ("-" * line.length)
        positions[line] ||= idx
      end
    end

    missing = REQUIRED_SECTIONS.reject { |s| positions.key?(s) }
    if missing.any?
      return [Finding.new(
        "Missing commit message sections",
        "#{label}: body must include #{REQUIRED_SECTIONS.join(', ')} with matching '-' underlines " \
        "(missing: #{missing.join(', ')}); see CONTRIBUTING.md"
      )]
    end

    order = REQUIRED_SECTIONS.map { |s| positions[s] }
    unless order == order.sort
      return [Finding.new(
        "Commit message sections out of order",
        "#{label}: sections must appear in order #{REQUIRED_SECTIONS.join(' -> ')}"
      )]
    end

    []
  end

  def parse_numstat(output)
    added = 0
    deleted = 0
    output.each_line(chomp: true) do |line|
      a, d, _path = line.split("\t", 3)
      next if a.nil? || d.nil? || a == "-" || d == "-"

      added += a.to_i
      deleted += d.to_i
    end
    [added, deleted]
  end

  def parse_added_deleted_lines(diff_text)
    per_file = Hash.new { |h, k| h[k] = { added: [], deleted: [] } }
    current_file = nil

    diff_text.each_line(chomp: true) do |line|
      if line.start_with?("diff --git ")
        current_file = nil
      elsif line.start_with?("+++ b/")
        current_file = line.delete_prefix("+++ b/")
      elsif line.start_with?("+++ /dev/null")
        # Deletion: keep the --- a/<path> path recorded just before +++.
      elsif line.start_with?("--- a/")
        current_file ||= line.delete_prefix("--- a/")
      elsif current_file && line.start_with?("+") && !line.start_with?("+++")
        content = line[1..].strip
        per_file[current_file][:added] << content unless content.empty?
      elsif current_file && line.start_with?("-") && !line.start_with?("---")
        content = line[1..].strip
        per_file[current_file][:deleted] << content unless content.empty?
      end
    end

    per_file
  end

  def check_range(base:, head: "HEAD", chdir: nil)
    commits = git("rev-list", "--reverse", "--no-merges", "#{base}..#{head}", chdir: chdir).lines(chomp: true)
    return [] if commits.empty?

    findings = []

    commits.each do |sha|
      msg = git("log", "-1", "--pretty=%B", sha, chdir: chdir)
      findings.concat(check_commit_message(sha, msg))
    end

    return findings if commits.size == 1

    # Multi-commit intra-PR churn checks.
    net_files = git("diff", "--no-renames", "--name-only", "#{base}..#{head}", chdir: chdir).lines(chomp: true)
    net_file_set = net_files.each_with_object({}) { |f, h| h[f] = true }

    touched_files = {}
    gross_added = 0
    gross_deleted = 0
    introduced = Hash.new { |h, k| h[k] = Hash.new(0) }
    self_churn_by_file = Hash.new(0)

    commits.each do |sha|
      files = git("diff-tree", "--no-commit-id", "--name-only", "--no-renames", "-r", sha, chdir: chdir).lines(chomp: true)
      files.each { |f| touched_files[f] = true }

      a, d = parse_numstat(git("show", "--format=", "--numstat", "--no-renames", sha, chdir: chdir))
      gross_added += a
      gross_deleted += d

      diff_text = git("show", "--format=", "--unified=0", "--no-renames", sha, chdir: chdir)
      per_file = parse_added_deleted_lines(diff_text)
      per_file.each do |path, changes|
        changes[:deleted].each do |line|
          if introduced[path][line].positive?
            introduced[path][line] -= 1
            self_churn_by_file[path] += 1
          end
        end
        changes[:added].each do |line|
          introduced[path][line] += 1
        end
      end
    end

    ghost_files = touched_files.keys.reject { |f| net_file_set.key?(f) }.sort
    if ghost_files.any?
      findings << Finding.new(
        "Intermediate commits modify files with zero net change",
        "Files modified and reverted within #{commits.size} commits (#{ghost_files.join(', ')}); " \
        "squash intermediate commits (see CONTRIBUTING.md)"
      )
    end

    net_added, net_deleted = parse_numstat(git("diff", "--numstat", "--no-renames", "#{base}..#{head}", chdir: chdir))
    total_self_churn = self_churn_by_file.values.sum
    self_churn_ratio = total_self_churn.to_f / [net_added, 1].max

    if total_self_churn >= SELF_CHURN_MIN_LINES && self_churn_ratio > SELF_CHURN_MAX_RATIO
      top_files = self_churn_by_file.sort_by { |_, count| -count }.first(3).map { |f, c| "#{f} (#{c})" }.join(", ")
      findings << Finding.new(
        "Intra-PR commit self-churn",
        "Later commits delete #{total_self_churn} lines introduced by earlier commits in this PR " \
        "(net added: #{net_added}, ratio: #{format('%.2f', self_churn_ratio)}; files: #{top_files}). " \
        "Squash intermediate iterations or split by logical layer (see CONTRIBUTING.md)"
      )
    end

    gross_total = gross_added + gross_deleted
    net_total = net_added + net_deleted
    wasted = gross_total - net_total
    if (net_total.zero? && gross_total.positive?) ||
       (wasted >= GROSS_WASTE_MIN_LINES && gross_total > net_total * GROSS_TO_NET_MAX_RATIO)
      findings << Finding.new(
        "Excessive gross-to-net commit churn",
        "#{commits.size} commits touch #{gross_total} lines (+#{gross_added}/-#{gross_deleted}) " \
        "for a net diff of #{net_total} lines (+#{net_added}/-#{net_deleted}); " \
        "squash intermediate commits (see CONTRIBUTING.md)"
      )
    end

    findings
  end

  def property(value)
    value.to_s.gsub("%", "%25").gsub("\r", "%0D").gsub("\n", "%0A").gsub(":", "%3A").gsub(",", "%2C")
  end

  def report_error(finding)
    body = finding.message.gsub("%", "%25").gsub("\r", "%0D").gsub("\n", "%0A")
    puts "::error title=#{property(finding.title)}::#{body}"
  end

  def valid_message(subject)
    <<~MSG
      #{subject}

      Motivation
      ----------
      Explain the defect or requirement.

      Modifications
      -------------
      Describe the contract change.

      Results
      -------
      State the resulting behaviour.
    MSG
  end

  def init_fixture_repo(dir)
    git("init", "-q", "-b", "main", chdir: dir)
    git("config", "user.name", "Test Author", chdir: dir)
    git("config", "user.email", "test@example.com", chdir: dir)
    File.write(File.join(dir, "base.txt"), "initial\n")
    git("add", "base.txt", chdir: dir)
    git("commit", "-q", "-m", "initial commit", chdir: dir)
    git("rev-parse", "HEAD", chdir: dir).strip
  end

  def add_commit(dir, files, message)
    files.each do |rel, content|
      path = File.join(dir, rel)
      if content.nil?
        File.delete(path) if File.exist?(path)
        git("rm", "-q", rel, chdir: dir)
      else
        File.write(path, content)
        git("add", rel, chdir: dir)
      end
    end
    git("commit", "-q", "-m", message, chdir: dir)
    git("rev-parse", "HEAD", chdir: dir).strip
  end

  def self_test
    failures = []
    assert = lambda do |name, cond|
      unless cond
        warn "FAIL: #{name}"
        failures << name
      end
    end

    # 1. Clean single commit passes.
    Dir.mktmpdir do |dir|
      base = init_fixture_repo(dir)
      add_commit(dir, { "a.cxx" => "int f() { return 1; }\n" }, valid_message("CXXCBC-1: add helper"))
      f = check_range(base: base, head: "HEAD", chdir: dir)
      assert.call("clean single commit passes", f.empty?)
    end

    # 2. Clean two-commit logical split (foundation + caller) passes.
    Dir.mktmpdir do |dir|
      base = init_fixture_repo(dir)
      add_commit(dir, { "helper.hxx" => "int helper();\n" * 10 }, valid_message("CXXCBC-2: add helper declaration"))
      add_commit(dir, { "caller.cxx" => "int use() { return helper(); }\n" * 10 }, valid_message("CXXCBC-2: use helper in caller"))
      f = check_range(base: base, head: "HEAD", chdir: dir)
      assert.call("clean foundation + caller split passes", f.empty?)
    end

    # 3. Ghost file (added in commit 1, deleted in commit 2) fails.
    Dir.mktmpdir do |dir|
      base = init_fixture_repo(dir)
      add_commit(dir, { "scratch.txt" => "temp\n", "real.cxx" => "int x = 1;\n" }, valid_message("CXXCBC-3: draft"))
      add_commit(dir, { "scratch.txt" => nil }, valid_message("CXXCBC-3: remove scratch"))
      f = check_range(base: base, head: "HEAD", chdir: dir)
      assert.call("ghost file fails", f.any? { |x| x.title.include?("zero net change") })
    end

    # 4. Intra-PR self-churn (commit 2 rewrites lines added in commit 1) fails.
    Dir.mktmpdir do |dir|
      base = init_fixture_repo(dir)
      v1 = (1..20).map { |i| "int old_line_#{i} = #{i};\n" }.join
      v2 = (1..20).map { |i| "int new_line_#{i} = #{i * 2};\n" }.join
      add_commit(dir, { "cache.cxx" => v1 }, valid_message("CXXCBC-4: add initial cache"))
      add_commit(dir, { "cache.cxx" => v2 }, valid_message("CXXCBC-4: rewrite cache"))
      f = check_range(base: base, head: "HEAD", chdir: dir)
      assert.call("intra-PR self-churn fails", f.any? { |x| x.title == "Intra-PR commit self-churn" })
      assert.call("gross-to-net churn fails", f.any? { |x| x.title == "Excessive gross-to-net commit churn" })
    end

    # 5. Small glue edit across logical split (1 rewritten line out of 25) passes.
    Dir.mktmpdir do |dir|
      base = init_fixture_repo(dir)
      v1 = (1..25).map { |i| "int step_#{i} = #{i};\n" }.join
      v2 = v1.sub("int step_25 = 25;\n", "int step_25 = 26;\n")
      add_commit(dir, { "core.cxx" => v1 }, valid_message("CXXCBC-5: add core layer"))
      add_commit(dir, { "core.cxx" => v2, "api.cxx" => "int api() { return 0; }\n" * 5 },
                 valid_message("CXXCBC-5: expose public API"))
      f = check_range(base: base, head: "HEAD", chdir: dir)
      assert.call("small glue edit in logical split passes", f.empty?)
    end

    # 6. Fixup/WIP subject fails.
    Dir.mktmpdir do |dir|
      base = init_fixture_repo(dir)
      add_commit(dir, { "a.cxx" => "int a = 1;\n" }, valid_message("fixup! CXXCBC-6: tweak"))
      f = check_range(base: base, head: "HEAD", chdir: dir)
      assert.call("fixup subject fails", f.any? { |x| x.title == "Fixup or iteration commit subject" })
    end

    # 7. Over-72-column body line fails; long URL and single identifier pass.
    Dir.mktmpdir do |dir|
      base = init_fixture_repo(dir)
      long_msg = <<~MSG
        CXXCBC-7: check wrapping

        Motivation
        ----------
        This unwrapped line exceeds the seventy-two column limit for commit message bodies.

        Modifications
        -------------
        Keep lines wrapped.

        Results
        -------
        Readable log output.
      MSG
      add_commit(dir, { "a.cxx" => "int a = 1;\n" }, long_msg)
      f = check_range(base: base, head: "HEAD", chdir: dir)
      assert.call("over-72 body line fails", f.any? { |x| x.title.include?("exceeds 72 columns") })
    end

    Dir.mktmpdir do |dir|
      base = init_fixture_repo(dir)
      exempt_msg = <<~MSG
        CXXCBC-7: allow long URL and long symbol

        Motivation
        ----------
        See https://github.com/couchbase/couchbase-cxx-client/commit/31a1424e31d748415e8383c4d13b7a06318214b7

        Modifications
        -------------
        Add
          a_very_long_single_identifier_test_name_that_exceeds_seventy_two_columns_by_itself

        Results
        -------
        Exemptions pass.
      MSG
      add_commit(dir, { "a.cxx" => "int a = 1;\n" }, exempt_msg)
      f = check_range(base: base, head: "HEAD", chdir: dir)
      assert.call("URL and single-token long line pass", f.empty?)
    end

    # 8. Missing Motivation/Modifications/Results sections fail; subject-only passes.
    Dir.mktmpdir do |dir|
      base = init_fixture_repo(dir)
      add_commit(dir, { "a.cxx" => "int a = 1;\n" }, "CXXCBC-8: unlabelled body\n\nJust a loose paragraph.\n")
      f = check_range(base: base, head: "HEAD", chdir: dir)
      assert.call("unlabelled body fails section check", f.any? { |x| x.title == "Missing commit message sections" })
    end

    Dir.mktmpdir do |dir|
      base = init_fixture_repo(dir)
      add_commit(dir, { "a.cxx" => "int a = 1;\n" }, "CXXCBC-8: subject only commit")
      f = check_range(base: base, head: "HEAD", chdir: dir)
      assert.call("subject-only commit passes", f.empty?)
    end

    puts failures.empty? ? "ok" : "#{failures.size} failures"
    failures.empty? ? 0 : 1
  end

  def main(argv)
    return self_test if argv == ["--self-test"]

    base = ENV.fetch("CB_COMMIT_HISTORY_BASE", nil)
    head = ENV.fetch("CB_COMMIT_HISTORY_HEAD", "HEAD")

    OptionParser.new do |opts|
      opts.banner = "usage: bin/check-commit-history.rb [--self-test | --base <ref> [--head <ref>]]"
      opts.on("--base REF", "Base commit or ref") { |v| base = v }
      opts.on("--head REF", "Head commit or ref (default: HEAD)") { |v| head = v }
    end.parse!(argv)

    raise Error, "missing --base <ref> (or CB_COMMIT_HISTORY_BASE)" if base.nil? || base.empty?

    findings = check_range(base: base, head: head)
    if findings.any?
      findings.each { |f| report_error(f) }
      return 1
    end

    puts "ok: commit history in #{short_sha(git('rev-parse', base).strip)}..#{short_sha(git('rev-parse', head).strip)} is clean"
    0
  rescue OptionParser::ParseError, Error => e
    warn e.message
    1
  end
end

exit CheckCommitHistory.main(ARGV) if $PROGRAM_NAME == __FILE__
