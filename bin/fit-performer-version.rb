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

# Derives the Docker image tag for a FIT performer snapshot build, matching
# cmake/DeriveVersion.cmake with '+' replaced by '_' (as Docker tags forbid '+').
# Release commits (distance 0 from a version tag) and commits without a reachable
# version tag are skipped.
#
#   bin/fit-performer-version.rb tag IMAGE@DIGEST [DIR]  # fit-performer-image.yml
#   bin/fit-performer-version.rb --self-test             # run built-in fixture checks
#
# fit-performer-image.yml runs `tag` on branch pushes only, where the checkout is
# the workflow's own commit.

require "open3"

# A CI shell may have no UTF-8 locale, and CMakeLists.txt is not ASCII.
Encoding.default_external = Encoding::UTF_8

module FitPerformerVersion
  class Error < StandardError; end

  DESCRIBE = /\A(?<tag_ver>\d+\.\d+\.\d+)(?:-(?<tag_pre>[A-Za-z0-9.]+))?-(?<commits>\d+)-g(?<hash>[0-9a-f]+)\z/
  PINNED_IMAGE = /\A(?<name>ghcr\.io\/[a-z0-9._\/-]+)@sha256:[0-9a-f]{64}\z/

  module_function

  # Returns project(couchbase_cxx_client ... VERSION "X.Y.Z" ...) from CMakeLists.txt.
  def project_version(cmakelists)
    in_project = false
    matched_name = false
    version = nil

    cmakelists.each_line(chomp: true) do |raw|
      line = raw.sub(/#.*/, "")
      if !in_project
        next unless line.match?(/\A\s*project\s*\(/i)

        in_project = true
        matched_name = false
        version = nil
      end

      matched_name ||= line.match?(/\bcouchbase_cxx_client\b/)
      if (m = line.match(/\bVERSION\s+"?(\d+\.\d+\.\d+)"?/))
        version = m[1]
      end

      next unless line.include?(")")

      return version if matched_name && version

      in_project = false
    end

    raise Error, "CMakeLists.txt: no project(couchbase_cxx_client VERSION ...) found"
  end

  # Mirrors cmake/DeriveVersion.cmake for snapshot builds (BUILD_NUMBER=1).
  # Returns [semver, image_tag] or [nil, reason] when no snapshot tag applies.
  def snapshot_tag(proj_version, describe)
    m = DESCRIBE.match(describe.to_s.strip)
    return [nil, "git describe (#{describe.inspect}) did not yield <version>-<commits>-g<hash>"] unless m

    if m[:commits] == "0"
      label = m[:tag_pre] ? "#{m[:tag_ver]}-#{m[:tag_pre]}" : m[:tag_ver]
      return [nil, "SDK version #{label} is a release tag"]
    end

    semver = if m[:tag_ver] == proj_version
               if m[:tag_pre]
                 "#{m[:tag_ver]}-#{m[:tag_pre]}.dev.#{m[:commits]}+1.#{m[:hash]}"
               else
                 "#{m[:tag_ver]}+#{m[:commits]}.1.#{m[:hash]}"
               end
             else
               "#{proj_version}-dev.#{m[:commits]}+1.#{m[:hash]}"
             end
    [semver, semver.tr("+", "_")]
  end

  def git(dir, *args)
    out, err, status = Open3.capture3("git", "-C", dir, *args)
    raise Error, "git #{args.join(' ')} failed: #{err.strip}" unless status.success?

    out.strip
  end

  def describe(dir)
    if git(dir, "rev-parse", "--is-shallow-repository") == "true"
      git(dir, "fetch", "--quiet", "--unshallow", "--tags", "--no-recurse-submodules", "origin")
    end
    git(dir, "describe", "--always", "--long", "HEAD")
  end

  def tag(pinned, dir)
    image = PINNED_IMAGE.match(pinned.to_s)
    raise Error, "not a pinned ghcr.io image: #{pinned.inspect}" unless image

    proj = project_version(File.read(File.join(dir, "CMakeLists.txt")))
    semver, result = snapshot_tag(proj, describe(dir))
    if semver.nil?
      puts "#{result}; not tagging"
      return 0
    end

    tagged = "#{image[:name]}:#{result}"
    puts "SDK version #{semver}, tagged #{result}"
    # --prefer-index=false: the tag points at the pushed digest itself, not at a new index.
    system("docker", "buildx", "imagetools", "create", "--prefer-index=false", "--tag", tagged, pinned,
           exception: true)
    summary = ENV.fetch("GITHUB_STEP_SUMMARY", nil)
    File.write(summary, "🔖 `#{tagged}`\n", mode: "a") if summary && !summary.empty?
    0
  end

  def self_test
    failures = []
    assert = lambda do |name, cond|
      unless cond
        warn "FAIL: #{name}"
        failures << name
      end
    end

    cases = {
      ["1.6.0", "1.5.1-45-gabcdef0"] => ["1.6.0-dev.45+1.abcdef0", "1.6.0-dev.45_1.abcdef0"],
      ["1.5.2", "1.5.1-3-g1234567"] => ["1.5.2-dev.3+1.1234567", "1.5.2-dev.3_1.1234567"],
      ["1.6.0", "1.6.0-rc.1-5-gabcdef0"] => ["1.6.0-rc.1.dev.5+1.abcdef0", "1.6.0-rc.1.dev.5_1.abcdef0"],
      ["1.5.1", "1.5.1-45-gabcdef0"] => ["1.5.1+45.1.abcdef0", "1.5.1_45.1.abcdef0"],
      ["1.6.0", "1.6.0-0-gabcdef0"] => nil,
      ["1.6.0", "1.6.0-rc.1-0-gabcdef0"] => nil,
      ["1.6.0", "abcdef0"] => nil,
      ["1.6.0", "pre-foldfixups-backup-4-gabcdef0"] => nil,
    }
    cases.each do |(proj, desc), expected|
      semver, tag_or_reason = snapshot_tag(proj, desc)
      if expected.nil?
        assert.call("skip #{proj} / #{desc}", semver.nil? && !tag_or_reason.empty?)
      else
        assert.call("tag #{proj} / #{desc}", [semver, tag_or_reason] == expected)
      end
    end

    # Parse the real repository CMakeLists.txt.
    real_version = project_version(File.read(File.join(__dir__, "..", "CMakeLists.txt")))
    assert.call("real CMakeLists.txt version", real_version.match?(/\A\d+\.\d+\.\d+\z/))

    puts failures.empty? ? "ok" : "#{failures.size} failures"
    failures.empty? ? 0 : 1
  end

  def main(argv)
    return self_test if argv == ["--self-test"]

    case argv[0]
    when "tag"
      raise Error, "usage: bin/fit-performer-version.rb tag IMAGE@DIGEST [DIR]" unless [2, 3].include?(argv.size)

      tag(argv[1], argv[2] || ".")
    else
      raise Error, "usage: bin/fit-performer-version.rb {tag IMAGE@DIGEST [DIR] | --self-test}"
    end
  rescue Error => e
    warn e.message
    1
  end
end

exit FitPerformerVersion.main(ARGV) if $PROGRAM_NAME == __FILE__
