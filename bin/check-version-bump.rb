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

# Checks the CMake project version (and, on final release tags, README.md's
# CPMAddPackage snippet) against the release tags on origin:
#
# * on branches and pull requests, a CMakeLists.txt version that is already
#   tagged on another commit fails: after a release, the next change bumps
#   CMakeLists.txt to the next minor version on main (e.g. 1.6.0) or next patch
#   version on release-MAJOR.MINOR (e.g. 1.5.2). The tagged release commit
#   itself passes, as do commits carrying only a pre-release tag (e.g.
#   1.6.0-rc.1) for the target version.
# * on a release-MAJOR.MINOR branch or pull request, CMakeLists.txt must keep
#   the branch's MAJOR.MINOR prefix.
# * on a release tag push (GITHUB_REF refs/tags/<tag>), CMakeLists.txt must
#   equal the tag's base MAJOR.MINOR.PATCH; on a final release tag (no
#   pre-release suffix), README.md's CPMAddPackage GIT_TAG and VERSION must
#   also equal the tag.
#
# Tags are read with git ls-remote, so a shallow checkout without tags is
# enough.
#
#   bin/check-version-bump.rb              # from the repository root
#   bin/check-version-bump.rb --self-test  # run built-in fixture checks

require "open3"

# A CI shell may have no UTF-8 locale, and CMakeLists.txt is not ASCII.
Encoding.default_external = Encoding::UTF_8

module CheckVersionBump
  class Error < StandardError; end

  Finding = Struct.new(:path, :line, :title, :message)

  RELEASE_TAG = /\A(\d+\.\d+\.\d+)(?:-[0-9A-Za-z.]+)?\z/
  RELEASE_BRANCH = /\Arelease-(\d+\.\d+)\z/

  module_function

  def git(*args)
    out, err, status = Open3.capture3("git", *args)
    raise Error, "git #{args.join(' ')} failed: #{err.strip}" unless status.success?

    out
  end

  # The commit a tag points at, or nil when origin has no such tag.
  def tagged_commit(tag)
    refs = git("ls-remote", "--tags", "origin", "refs/tags/#{tag}", "refs/tags/#{tag}^{}").lines.to_h do |line|
      sha, ref = line.split
      [ref, sha]
    end
    # An annotated tag lists the tag object and, with ^{}, the commit it points at.
    refs["refs/tags/#{tag}^{}"] || refs["refs/tags/#{tag}"]
  end

  def current_branch
    out, _err, status = Open3.capture3("git", "symbolic-ref", "--short", "-q", "HEAD")
    status.success? ? out.strip : nil
  end

  # Returns [version, line_number] for project(couchbase_cxx_client ... VERSION "X.Y.Z" ...).
  def parse_cmake_version(text)
    in_project = false
    matched_name = false
    version = nil
    version_line = nil

    text.each_line(chomp: true).with_index(1) do |raw, lineno|
      line = raw.sub(/#.*/, "")
      if !in_project
        next unless line.match?(/\A\s*project\s*\(/i)

        in_project = true
        matched_name = false
        version = nil
        version_line = nil
      end

      matched_name ||= line.match?(/\bcouchbase_cxx_client\b/)
      if (m = line.match(/\bVERSION\s+"?(\d+\.\d+\.\d+)"?/))
        version = m[1]
        version_line = lineno
      end

      next unless line.include?(")")

      return [version, version_line] if matched_name && version

      in_project = false
    end

    raise Error, "CMakeLists.txt: no project(couchbase_cxx_client VERSION ...) found"
  end

  # Returns {"GIT_TAG" => [value, line], "VERSION" => [value, line]} from README.md's
  # CPMAddPackage(NAME couchbase_cxx_client ...) snippet.
  def parse_readme_versions(text)
    in_cpm = false
    matched_name = false
    pending_key = nil
    fields = {}

    text.each_line(chomp: true).with_index(1) do |line, lineno|
      if !in_cpm
        next unless line.match?(/\A\s*CPMAddPackage\s*\(/)

        in_cpm = true
        matched_name = false
        pending_key = nil
        fields = {}
      end

      matched_name ||= line.match?(/\bcouchbase_cxx_client\b/)

      if pending_key
        stripped = line.strip
        unless stripped.empty?
          value = stripped.delete_suffix(")").delete_prefix('"').delete_suffix('"')
          fields[pending_key] = [value, lineno]
          pending_key = nil
        end
      elsif (m = line.match(/\b(GIT_TAG|VERSION)\b(?:\s+"?([^\s")]+)"?)?/))
        if m[2]
          fields[m[1]] = [m[2], lineno]
        else
          pending_key = m[1]
        end
      end

      next unless line.include?(")")

      return fields if matched_name && fields.key?("GIT_TAG") && fields.key?("VERSION")

      in_cpm = false
    end

    raise Error, "README.md: no CPMAddPackage GIT_TAG/VERSION for couchbase_cxx_client found"
  end

  # Next development version after a tagged release: next patch on release-MAJOR.MINOR,
  # next minor on main or any other branch.
  def next_version(version, target_branch)
    major, minor, patch = version.split(".").map(&:to_i)
    if target_branch.to_s.match?(RELEASE_BRANCH)
      "#{major}.#{minor}.#{patch + 1}"
    else
      "#{major}.#{minor + 1}.0"
    end
  end

  def resolve_target_branch(ref:, base_ref:, ref_name:, local_branch:)
    return base_ref unless base_ref.to_s.empty?
    return ref_name if ref.to_s.start_with?("refs/heads/") && !ref_name.to_s.empty?

    local_branch
  end

  def check(cmakelists:, readme:, head:, ref:, base_ref:, ref_name:, local_branch:, tagged_commit:)
    cmake_version, cmake_line = parse_cmake_version(cmakelists)
    findings = []

    if ref.to_s.start_with?("refs/tags/")
      tag = ref.delete_prefix("refs/tags/")
      m = tag.match(RELEASE_TAG)
      return findings unless m

      base_version = m[1]
      prerelease = tag != base_version

      if cmake_version != base_version
        findings << Finding.new(
          "CMakeLists.txt",
          cmake_line,
          "Version does not match the tag",
          "#{cmake_version} is tagged as #{tag}. Set project VERSION to #{base_version} before tagging."
        )
      end

      unless prerelease
        parse_readme_versions(readme).each do |field, (value, line)|
          next if value == tag

          findings << Finding.new(
            "README.md",
            line,
            "README version does not match the tag",
            "CPMAddPackage #{field} is #{value}, expected #{tag}. Update README.md before tagging."
          )
        end
      end
      return findings
    end

    target_branch = resolve_target_branch(ref: ref, base_ref: base_ref, ref_name: ref_name, local_branch: local_branch)
    if (m = target_branch.to_s.match(RELEASE_BRANCH))
      expected_minor = m[1]
      unless cmake_version.start_with?("#{expected_minor}.")
        findings << Finding.new(
          "CMakeLists.txt",
          cmake_line,
          "Version does not match release branch",
          "#{cmake_version} does not match #{target_branch}; expected #{expected_minor}.x."
        )
      end
    end

    commit = tagged_commit.call(cmake_version)
    if commit && commit != head
      suggested = next_version(cmake_version, target_branch)
      branch_hint = target_branch.to_s.match?(/\A(?:main|release-\d+\.\d+)\z/) ? target_branch : "main"
      findings << Finding.new(
        "CMakeLists.txt",
        cmake_line,
        "Version already released",
        "#{cmake_version} is tagged on #{commit[0, 12]}. Bump project VERSION to #{suggested} before merging. " \
        "If #{branch_hint} already has, rebase this branch."
      )
    end

    findings
  end

  def error(finding)
    puts "::error file=#{finding.path},line=#{finding.line},title=#{finding.title}::#{finding.message}"
  end

  def self_test
    cmake_for = lambda do |v|
      <<~CMAKE
        cmake_minimum_required(VERSION 3.19)

        project(
          couchbase_cxx_client
          VERSION "#{v}"
          LANGUAGES CXX C)
      CMAKE
    end
    readme_for = lambda do |git_tag, ver|
      <<~MD
        ```cmake
        CPMAddPackage(
          NAME
          couchbase_cxx_client
          GIT_TAG
          #{git_tag}
          VERSION
          #{ver}
          GITHUB_REPOSITORY
          "couchbase/couchbase-cxx-client")
        ```
      MD
    end

    tags = {"1.5.1" => "33c90f28cede04652cfb7edae748b84fe82c39a1", "1.6.0-rc.1" => "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}
    lookup = ->(t) { tags[t] }
    head = "eb65b03be0e6627ac10cfb648ce52e1b439f06c5"

    failures = []
    assert = lambda do |name, cond|
      unless cond
        warn "FAIL: #{name}"
        failures << name
      end
    end

    # Parsing tests (including single-line project() and exact line numbers).
    v, line = parse_cmake_version(cmake_for.call("1.6.0"))
    assert.call("parse multiline cmake", v == "1.6.0" && line == 5)
    v2, line2 = parse_cmake_version("cmake_minimum_required(VERSION 3.19)\nproject(couchbase_cxx_client VERSION 1.6.0 LANGUAGES CXX)\n")
    assert.call("parse single-line cmake", v2 == "1.6.0" && line2 == 2)
    rm = parse_readme_versions(readme_for.call("1.5.1", "1.5.1"))
    assert.call("parse multiline readme", rm == {"GIT_TAG" => ["1.5.1", 6], "VERSION" => ["1.5.1", 8]})
    rm2 = parse_readme_versions("CPMAddPackage(NAME couchbase_cxx_client\n  GIT_TAG 1.6.0\n  VERSION \"1.6.0\")\n")
    assert.call("parse inline readme", rm2 == {"GIT_TAG" => ["1.6.0", 2], "VERSION" => ["1.6.0", 3]})

    # Branch / PR scenarios.
    f = check(cmakelists: cmake_for.call("1.6.0"), readme: readme_for.call("1.5.1", "1.5.1"),
              head: head, ref: "refs/heads/main", base_ref: "", ref_name: "main", local_branch: "main",
              tagged_commit: lookup)
    assert.call("unreleased 1.6.0 on main passes (even when 1.6.0-rc.1 is tagged)", f.empty?)

    f = check(cmakelists: cmake_for.call("1.5.1"), readme: readme_for.call("1.5.1", "1.5.1"),
              head: head, ref: "refs/pull/1/merge", base_ref: "main", ref_name: "1/merge", local_branch: nil,
              tagged_commit: lookup)
    assert.call("released 1.5.1 on main PR fails and suggests 1.6.0",
                f.size == 1 && f[0].line == 5 && f[0].message.include?("1.6.0") && f[0].message.include?("main"))

    f = check(cmakelists: cmake_for.call("1.5.1"), readme: readme_for.call("1.5.1", "1.5.1"),
              head: head, ref: "refs/pull/2/merge", base_ref: "release-1.5", ref_name: "2/merge", local_branch: nil,
              tagged_commit: lookup)
    assert.call("released 1.5.1 on release-1.5 PR fails and suggests 1.5.2",
                f.size == 1 && f[0].message.include?("1.5.2") && f[0].message.include?("release-1.5"))

    f = check(cmakelists: cmake_for.call("1.5.1"), readme: readme_for.call("1.5.1", "1.5.1"),
              head: tags["1.5.1"], ref: "refs/heads/main", base_ref: "", ref_name: "main", local_branch: "main",
              tagged_commit: lookup)
    assert.call("tagged release commit itself passes", f.empty?)

    f = check(cmakelists: cmake_for.call("1.6.0"), readme: readme_for.call("1.5.1", "1.5.1"),
              head: head, ref: "refs/pull/3/merge", base_ref: "release-1.5", ref_name: "3/merge", local_branch: nil,
              tagged_commit: lookup)
    assert.call("1.6.0 on release-1.5 fails branch minor check",
                f.size == 1 && f[0].title == "Version does not match release branch")

    # Tag push scenarios.
    f = check(cmakelists: cmake_for.call("1.6.0"), readme: readme_for.call("1.6.0", "1.6.0"),
              head: head, ref: "refs/tags/1.6.0", base_ref: "", ref_name: "1.6.0", local_branch: nil,
              tagged_commit: lookup)
    assert.call("final tag 1.6.0 with matching CMakeLists and README passes", f.empty?)

    f = check(cmakelists: cmake_for.call("1.5.1"), readme: readme_for.call("1.5.1", "1.5.1"),
              head: head, ref: "refs/tags/1.6.0", base_ref: "", ref_name: "1.6.0", local_branch: nil,
              tagged_commit: lookup)
    assert.call("final tag 1.6.0 on 1.5.1 tree fails CMakeLists and both README fields",
                f.size == 3 && f.map(&:path) == ["CMakeLists.txt", "README.md", "README.md"])

    f = check(cmakelists: cmake_for.call("1.6.0"), readme: readme_for.call("1.5.1", "1.5.1"),
              head: head, ref: "refs/tags/1.6.0", base_ref: "", ref_name: "1.6.0", local_branch: nil,
              tagged_commit: lookup)
    assert.call("final tag 1.6.0 with stale README fails on README.md",
                f.size == 2 && f.map(&:path).uniq == ["README.md"])

    f = check(cmakelists: cmake_for.call("1.6.0"), readme: readme_for.call("1.5.1", "1.5.1"),
              head: head, ref: "refs/tags/1.6.0-rc.1", base_ref: "", ref_name: "1.6.0-rc.1", local_branch: nil,
              tagged_commit: lookup)
    assert.call("pre-release tag 1.6.0-rc.1 with CMakeLists 1.6.0 and README 1.5.1 passes", f.empty?)

    f = check(cmakelists: cmake_for.call("1.5.1"), readme: readme_for.call("1.5.1", "1.5.1"),
              head: head, ref: "refs/tags/1.6.0-rc.1", base_ref: "", ref_name: "1.6.0-rc.1", local_branch: nil,
              tagged_commit: lookup)
    assert.call("pre-release tag 1.6.0-rc.1 with CMakeLists 1.5.1 fails",
                f.size == 1 && f[0].path == "CMakeLists.txt")

    f = check(cmakelists: cmake_for.call("1.5.1"), readme: readme_for.call("1.5.1", "1.5.1"),
              head: head, ref: "refs/tags/pre-foldfixups-backup", base_ref: "", ref_name: "pre-foldfixups-backup",
              local_branch: nil, tagged_commit: lookup)
    assert.call("non-release tag is ignored", f.empty?)

    puts failures.empty? ? "ok" : "#{failures.size} failures"
    failures.empty? ? 0 : 1
  end

  def main(argv)
    return self_test if argv == ["--self-test"]
    raise Error, "usage: bin/check-version-bump.rb [--self-test]" unless argv.empty?

    findings = check(
      cmakelists: File.read("CMakeLists.txt"),
      readme: File.exist?("README.md") ? File.read("README.md") : "",
      head: git("rev-parse", "HEAD").strip,
      ref: ENV.fetch("GITHUB_REF", ""),
      base_ref: ENV.fetch("GITHUB_BASE_REF", ""),
      ref_name: ENV.fetch("GITHUB_REF_NAME", ""),
      local_branch: current_branch,
      tagged_commit: method(:tagged_commit)
    )
    if findings.any?
      findings.each { |f| error(f) }
      return 1
    end
    puts "ok: CMakeLists.txt version agrees with the release tags"
    0
  rescue Error => e
    warn e.message
    1
  end
end

exit CheckVersionBump.main(ARGV) if $PROGRAM_NAME == __FILE__
