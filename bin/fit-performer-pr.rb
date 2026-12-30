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

# Resolves a Jira ticket tag for a pull request FIT performer image, tags a
# pushed image digest with that key, and upserts a single PR comment with local
# and CI run commands.
#
#   bin/fit-performer-pr.rb resolve-tag [OPTIONS]
#   bin/fit-performer-pr.rb tag [OPTIONS]
#   bin/fit-performer-pr.rb comment [OPTIONS]
#   bin/fit-performer-pr.rb --self-test
#
# Uses only the Ruby standard library plus the docker and gh CLIs.

require "json"
require "open3"
require "optparse"
require "stringio"
require "tmpdir"
require "uri"

Encoding.default_external = Encoding::UTF_8

module FitPerformerPr
  class Error < StandardError; end

  MARKER = "<!-- pr-fit-performer -->"
  DEFAULT_SERVER_URL = "https://github.com"
  DEFAULT_BOT_LOGIN = "github-actions[bot]"
  SHORT_SHA_LENGTH = 12

  TICKET_PREFIX = /\A[A-Z][A-Z0-9]+\z/
  TICKET_TAG = /\A[A-Z][A-Z0-9]+-[0-9]+\z/
  PR_NUMBER = /\A[1-9][0-9]*\z/
  COMMIT_SHA = /\A[0-9a-fA-F]{7,40}\z/
  REPO_SEGMENT = /(?!\.\.?\z)[A-Za-z0-9_.-]+/
  REPOSITORY = /\A#{REPO_SEGMENT}\/#{REPO_SEGMENT}\z/
  WORKFLOW_FILE = /\A(?!\.\.?\z)[A-Za-z0-9._-]+\.ya?ml\z/
  SERVER_URL = /\Ahttps:\/\/[A-Za-z0-9.-]+(?::[0-9]+)?\z/
  IMAGE_SEGMENT = /[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?/
  IMAGE_REPO = /ghcr\.io\/(?:#{IMAGE_SEGMENT}\/)+(?<package>#{IMAGE_SEGMENT})/
  PINNED_IMAGE = /\A(?<name>#{IMAGE_REPO})@sha256:[0-9a-f]{64}\z/
  TAGGED_IMAGE = /\A(?<name>#{IMAGE_REPO}):(?<tag>[A-Z][A-Z0-9]+-[0-9]+)\z/

  module_function

  def default_runner
    lambda do |argv, stdin_data: nil|
      opts = stdin_data.nil? ? {} : { stdin_data: stdin_data }
      out, err, status = Open3.capture3(*argv, **opts)
      [out, err, status.success?]
    rescue Errno::ENOENT => e
      raise Error, "required command not found: #{e.message}"
    end
  end

  def validate!(value, pattern, label)
    text = value.to_s.strip
    raise Error, "invalid #{label}: #{value.inspect}" unless text.match?(pattern)

    text
  end

  def match!(value, pattern, label)
    match = pattern.match(value.to_s.strip)
    raise Error, "invalid #{label}: #{value.inspect}" unless match

    match
  end

  def env_or_default(env, key, default)
    val = env.fetch(key, nil)
    val.nil? || val.empty? ? default : val
  end

  def command_error(out, err)
    msg = err.to_s.strip
    msg.empty? ? out.to_s.strip : msg
  end

  def extract_ticket(text, prefix)
    valid_prefix = validate!(prefix, TICKET_PREFIX, "ticket prefix")
    match = text.to_s.match(/(?<![A-Za-z0-9])#{Regexp.escape(valid_prefix)}-([0-9]+)(?![A-Za-z0-9])/i)
    match ? "#{valid_prefix}-#{match[1]}" : nil
  end

  def resolve_ticket(prefix:, title: nil, branch: nil)
    valid_prefix = validate!(prefix, TICKET_PREFIX, "ticket prefix")
    extract_ticket(title, valid_prefix) || extract_ticket(branch, valid_prefix)
  end

  def write_outputs(path, pairs)
    return if path.nil? || path.empty?

    File.open(path, "a") do |f|
      pairs.each do |key, value|
        text = value.to_s
        raise Error, "output value for #{key} contains a newline" if text.include?("\n") || text.include?("\r")

        f.puts("#{key}=#{text}")
      end
    end
  end

  def append_summary(path, line)
    return if path.nil? || path.empty?

    File.open(path, "a") { |f| f.puts(line) }
  end

  def resolve_tag(prefix:, title: nil, branch: nil, pr_number: nil, commit_sha: nil,
                  event_action: nil, previous_title: nil,
                  github_output: nil, step_summary: nil, out: $stdout)
    valid_prefix = validate!(prefix, TICKET_PREFIX, "ticket prefix")
    valid_pr = pr_number.to_s.strip.empty? ? nil : validate!(pr_number, PR_NUMBER, "pull request number")
    valid_sha = commit_sha.to_s.strip.empty? ? nil : validate!(commit_sha, COMMIT_SHA, "commit SHA").downcase

    tag = resolve_ticket(prefix: valid_prefix, title: title, branch: branch)
    outputs = {}
    outputs["pr-number"] = valid_pr if valid_pr
    outputs["commit-sha"] = valid_sha if valid_sha

    skip_reason = if tag.nil?
                    "no `#{valid_prefix}-<digits>` ticket key found in PR title or branch name"
                  elsif event_action == "edited" && !previous_title.to_s.empty? &&
                        resolve_ticket(prefix: valid_prefix, title: previous_title, branch: branch) == tag
                    "PR title edit did not change resolved ticket tag `#{tag}`"
                  end

    if skip_reason
      out.puts("Skipping FIT performer image build: #{skip_reason}")
      outputs["skip"] = "true"
      outputs["tag"] = ""
      write_outputs(github_output, outputs)
      append_summary(step_summary, "Skipped FIT performer image build: #{skip_reason}.")
      return 0
    end

    out.puts("Resolved FIT performer tag: #{tag}")
    outputs["skip"] = "false"
    outputs["tag"] = tag
    write_outputs(github_output, outputs)
    0
  end

  def tag_image(pinned:, tag:, github_output: nil, step_summary: nil, runner: default_runner, out: $stdout)
    image = match!(pinned, PINNED_IMAGE, "pinned ghcr.io image")
    valid_tag = validate!(tag, TICKET_TAG, "ticket tag")
    tagged = "#{image[:name]}:#{valid_tag}"

    # --prefer-index=false points the new tag at the existing manifest digest.
    cmd = ["docker", "buildx", "imagetools", "create", "--prefer-index=false", "--tag", tagged, pinned.strip]
    stdout, err, ok = runner.call(cmd)
    raise Error, "#{cmd.join(' ')} failed: #{command_error(stdout, err)}" unless ok

    out.puts("Tagged #{tagged} -> #{pinned.strip}")
    write_outputs(github_output, { "image" => tagged })
    append_summary(step_summary, "🔖 `#{tagged}`")
    0
  end

  def render_comment(image:, commit_sha:, repository:, fit_workflow:, server_url: DEFAULT_SERVER_URL)
    parsed = match!(image, TAGGED_IMAGE, "ticket-tagged ghcr.io image")
    valid_sha = validate!(commit_sha, COMMIT_SHA, "commit SHA").downcase
    valid_repo = validate!(repository, REPOSITORY, "repository")
    valid_workflow = validate!(fit_workflow, WORKFLOW_FILE, "workflow file")
    valid_server = validate!(server_url.to_s.strip.sub(%r{/+\z}, ""), SERVER_URL, "server URL")

    short_sha = valid_sha[0, SHORT_SHA_LENGTH]
    performer = "#{parsed[:package]}:#{parsed[:tag]}"
    workflow_url = "#{valid_server}/#{valid_repo}/actions/workflows/#{valid_workflow}"

    <<~MARKDOWN
      #{MARKER}
      ### FIT performer image

      Published for `#{short_sha}`:
      ```sh
      #{image.strip}
      ```

      Run FIT locally against this PR:

      ```sh
      fit run preset <preset-name> --performer #{performer}
      ```

      Or run it from the workflow [here](#{workflow_url}) with `performer_tag: #{parsed[:tag]}`.

      > [!NOTE]
      > _Each push to this PR replaces the image and edits this comment. The image is deleted 7 days after the last push._
    MARKDOWN
  end

  def marker_comment?(comment, bot_login:)
    return false unless comment.is_a?(Hash)

    body = comment["body"].to_s
    return false unless body == MARKER || body.start_with?("#{MARKER}\n") || body.start_with?("#{MARKER}\r\n")
    return true if bot_login.nil? || bot_login.empty?

    comment.dig("user", "login") == bot_login
  end

  def gh_api_prefix(server_url)
    host = URI.parse(server_url).host
    host && host != "github.com" ? ["gh", "api", "--hostname", host] : ["gh", "api"]
  end

  def find_existing_comment_id(repository:, pr_number:, server_url:, bot_login:, runner:)
    path = "/repos/#{repository}/issues/#{pr_number}/comments?per_page=100"
    stdout, err, ok = runner.call([*gh_api_prefix(server_url), "--paginate", "--slurp", path])
    raise Error, "gh api GET #{path} failed: #{command_error(stdout, err)}" unless ok

    parsed = JSON.parse(stdout)
    raise Error, "expected JSON array of comments, got #{parsed.class}" unless parsed.is_a?(Array)

    comments = parsed.first.is_a?(Array) ? parsed.flatten(1) : parsed
    existing = comments.select { |c| marker_comment?(c, bot_login: bot_login) }.last
    return nil unless existing

    id = existing["id"]
    raise Error, "existing comment has invalid id: #{id.inspect}" unless id.is_a?(Integer) && id.positive?

    id
  rescue JSON::ParserError => e
    raise Error, "failed to parse GitHub comments JSON: #{e.message}"
  end

  def upsert_comment(image:, pr_number:, commit_sha:, repository:, fit_workflow:,
                     server_url: DEFAULT_SERVER_URL, bot_login: DEFAULT_BOT_LOGIN,
                     runner: default_runner, out: $stdout)
    valid_pr = validate!(pr_number, PR_NUMBER, "pull request number")
    valid_repo = validate!(repository, REPOSITORY, "repository")
    valid_server = validate!(server_url.to_s.strip.sub(%r{/+\z}, ""), SERVER_URL, "server URL")
    body = render_comment(
      image: image,
      commit_sha: commit_sha,
      repository: valid_repo,
      fit_workflow: fit_workflow,
      server_url: valid_server
    )

    comment_id = find_existing_comment_id(
      repository: valid_repo,
      pr_number: valid_pr,
      server_url: valid_server,
      bot_login: bot_login,
      runner: runner
    )

    api = gh_api_prefix(valid_server)
    payload = JSON.generate({ "body" => body })
    if comment_id
      path = "/repos/#{valid_repo}/issues/comments/#{comment_id}"
      stdout, err, ok = runner.call([*api, "-X", "PATCH", path, "--input", "-", "--silent"], stdin_data: payload)
      raise Error, "gh api PATCH #{path} failed: #{command_error(stdout, err)}" unless ok

      out.puts("Updated comment #{comment_id} on PR ##{valid_pr}")
    else
      path = "/repos/#{valid_repo}/issues/#{valid_pr}/comments"
      stdout, err, ok = runner.call([*api, "-X", "POST", path, "--input", "-", "--silent"], stdin_data: payload)
      raise Error, "gh api POST #{path} failed: #{command_error(stdout, err)}" unless ok

      out.puts("Created comment on PR ##{valid_pr}")
    end
    0
  end

  def run_resolve_tag(argv, env: ENV, out: $stdout)
    opts = {
      prefix: env.fetch("TICKET_PREFIX", nil),
      title: env.fetch("PR_TITLE", nil),
      branch: env.fetch("BRANCH_NAME", nil),
      pr_number: env.fetch("PR_NUMBER", nil),
      commit_sha: env.fetch("COMMIT_SHA", nil),
      event_action: env.fetch("EVENT_ACTION", nil),
      previous_title: env.fetch("PREVIOUS_PR_TITLE", nil),
      github_output: env.fetch("GITHUB_OUTPUT", nil),
      step_summary: env.fetch("GITHUB_STEP_SUMMARY", nil),
    }

    OptionParser.new do |o|
      o.banner = "usage: bin/fit-performer-pr.rb resolve-tag --ticket-prefix PREFIX [OPTIONS]"
      o.on("--ticket-prefix PREFIX", "Jira project key prefix (e.g. CXXCBC, RCBC, PCBC)") { |v| opts[:prefix] = v }
      o.on("--pr-title TITLE", "Pull request title") { |v| opts[:title] = v }
      o.on("--branch-name BRANCH", "Pull request head branch name") { |v| opts[:branch] = v }
      o.on("--pr-number N", "Pull request number") { |v| opts[:pr_number] = v }
      o.on("--commit-sha SHA", "Pull request head commit SHA") { |v| opts[:commit_sha] = v }
      o.on("--event-action ACTION", "GitHub pull_request action") { |v| opts[:event_action] = v }
      o.on("--previous-title TITLE", "Previous PR title on edited events") { |v| opts[:previous_title] = v }
      o.on("--github-output PATH", "Path to GITHUB_OUTPUT file") { |v| opts[:github_output] = v }
      o.on("--step-summary PATH", "Path to GITHUB_STEP_SUMMARY file") { |v| opts[:step_summary] = v }
    end.parse!(argv)

    raise Error, "unexpected arguments: #{argv.join(' ')}" unless argv.empty?

    resolve_tag(**opts, out: out)
  end

  def run_tag(argv, env: ENV, runner: default_runner, out: $stdout)
    opts = {
      pinned: env.fetch("PINNED_IMAGE", nil),
      tag: env.fetch("TICKET_TAG", nil),
      github_output: env.fetch("GITHUB_OUTPUT", nil),
      step_summary: env.fetch("GITHUB_STEP_SUMMARY", nil),
    }

    OptionParser.new do |o|
      o.banner = "usage: bin/fit-performer-pr.rb tag --pinned-image IMAGE@DIGEST --tag TAG [OPTIONS]"
      o.on("--pinned-image IMAGE@DIGEST", "Pinned ghcr.io image digest") { |v| opts[:pinned] = v }
      o.on("--tag TAG", "Validated Jira ticket tag") { |v| opts[:tag] = v }
      o.on("--github-output PATH", "Path to GITHUB_OUTPUT file") { |v| opts[:github_output] = v }
      o.on("--step-summary PATH", "Path to GITHUB_STEP_SUMMARY file") { |v| opts[:step_summary] = v }
    end.parse!(argv)

    raise Error, "unexpected arguments: #{argv.join(' ')}" unless argv.empty?

    tag_image(**opts, runner: runner, out: out)
  end

  def run_comment(argv, env: ENV, runner: default_runner, out: $stdout)
    opts = {
      image: env.fetch("IMAGE", nil),
      pr_number: env.fetch("PR_NUMBER", nil),
      commit_sha: env.fetch("COMMIT_SHA", nil),
      repository: env.fetch("GITHUB_REPOSITORY", nil),
      fit_workflow: env.fetch("FIT_WORKFLOW", nil),
      server_url: env_or_default(env, "GITHUB_SERVER_URL", DEFAULT_SERVER_URL),
      bot_login: env.fetch("BOT_LOGIN", DEFAULT_BOT_LOGIN),
    }

    OptionParser.new do |o|
      o.banner = "usage: bin/fit-performer-pr.rb comment [OPTIONS]"
      o.on("--image IMAGE", "Full tagged image URI (ghcr.io/...:<TAG>)") { |v| opts[:image] = v }
      o.on("--pr-number N", "Pull request number") { |v| opts[:pr_number] = v }
      o.on("--commit-sha SHA", "Pull request head commit SHA") { |v| opts[:commit_sha] = v }
      o.on("--repository OWNER/REPO", "GitHub repository") { |v| opts[:repository] = v }
      o.on("--fit-workflow FILE", "FIT workflow filename (e.g. fit-test.yml)") { |v| opts[:fit_workflow] = v }
      o.on("--server-url URL", "GitHub server URL (default: https://github.com)") { |v| opts[:server_url] = v }
      o.on("--bot-login LOGIN", "Comment author login filter (empty disables filter)") { |v| opts[:bot_login] = v }
    end.parse!(argv)

    raise Error, "unexpected arguments: #{argv.join(' ')}" unless argv.empty?

    upsert_comment(**opts, runner: runner, out: out)
  end

  module SelfTest
    module_function

    def check(failures, name, cond)
      return if cond

      warn "FAIL: #{name}"
      failures << name
    end

    def check_error(failures, name)
      yield
      check(failures, name, false)
    rescue Error
      check(failures, name, true)
    end

    def test_ticket_extraction(failures)
      title_cases = {
        ["CXXCBC", "CXXCBC-1234: implement feature"] => "CXXCBC-1234",
        ["CXXCBC", "[cxxcbc-42] lowercase title"] => "CXXCBC-42",
        ["CXXCBC", "Fix crash (CxxCbc-900)"] => "CXXCBC-900",
        ["CXXCBC", "CXXCBC-100 and CXXCBC-200: multiple tickets"] => "CXXCBC-100",
        ["CXXCBC", "docs: update README"] => nil,
        ["CXXCBC", "NCBC-4484: wrong project key"] => nil,
        ["CXXCBC", "GOCBC-999: another project key"] => nil,
        ["CXXCBC", "MYCXXCBC-123: partial prefix match"] => nil,
        ["CXXCBC", "CXXCBC-123abc: trailing letters"] => nil,
        ["CXXCBC", "CXXCBC-: missing digits"] => nil,
        ["RCBC", "RCBC-555: Ruby ticket"] => "RCBC-555",
        ["PCBC", "pcbc-77: PHP ticket"] => "PCBC-77",
      }
      title_cases.each do |(prefix, title), expected|
        check(failures, "title #{prefix} / #{title.inspect}", FitPerformerPr.extract_ticket(title, prefix) == expected)
      end

      branch_cases = {
        ["CXXCBC", "chore: no ticket in title", "30-CXXCBC-915-fit-performer-caps"] => "CXXCBC-915",
        ["CXXCBC", "fix build", "avsej/cxxcbc-1234"] => "CXXCBC-1234",
        ["CXXCBC", "fix build", "feature_cxxcbc-77_retry"] => "CXXCBC-77",
        ["CXXCBC", "NCBC-4484: wrong title key", "avsej/cxxcbc-88-fix"] => "CXXCBC-88",
        ["CXXCBC", "CXXCBC-10: title wins", "avsej/cxxcbc-20-branch"] => "CXXCBC-10",
        ["CXXCBC", "chore: docs", "main"] => nil,
        ["CXXCBC", "chore: docs", "avsej/cleanup"] => nil,
      }
      branch_cases.each do |(prefix, title, branch), expected|
        actual = FitPerformerPr.resolve_ticket(prefix: prefix, title: title, branch: branch)
        check(failures, "resolve #{prefix} / #{title.inspect} / #{branch.inspect}", actual == expected)
      end
    end

    def test_resolve_tag(failures)
      io = StringIO.new
      Dir.mktmpdir("fit-performer-pr-test") do |dir|
        out_file = File.join(dir, "output")
        sum_file = File.join(dir, "summary")
        rc = FitPerformerPr.resolve_tag(
          prefix: "CXXCBC", title: "CXXCBC-1399: add PR image", branch: "main",
          pr_number: "42", commit_sha: "ABCDEF0123456789abcdef0123456789abcdef01",
          github_output: out_file, step_summary: sum_file, out: io
        )
        check(failures, "resolve_tag matched exit 0", rc.zero?)
        out_text = File.read(out_file)
        check(failures, "resolve_tag skip=false", out_text.include?("skip=false\n"))
        check(failures, "resolve_tag tag=CXXCBC-1399", out_text.include?("tag=CXXCBC-1399\n"))
        check(failures, "resolve_tag pr-number=42", out_text.include?("pr-number=42\n"))
        check(failures, "resolve_tag commit-sha lowercased", out_text.include?("commit-sha=abcdef0123456789abcdef0123456789abcdef01\n"))
        check(failures, "resolve_tag no skip summary when matched", !File.exist?(sum_file))

        skip_out = File.join(dir, "skip_output")
        skip_sum = File.join(dir, "skip_summary")
        rc_skip = FitPerformerPr.resolve_tag(
          prefix: "CXXCBC", title: "docs: fix typo", branch: "avsej/typo",
          pr_number: "   ", commit_sha: " ",
          github_output: skip_out, step_summary: skip_sum, out: io
        )
        check(failures, "resolve_tag skipped exit 0", rc_skip.zero?)
        check(failures, "resolve_tag skip=true", File.read(skip_out).include?("skip=true\n"))
        check(failures, "resolve_tag summary records skip", File.read(skip_sum).include?("CXXCBC-<digits>"))

        edit_same_out = File.join(dir, "edit_same_output")
        edit_same_sum = File.join(dir, "edit_same_summary")
        rc_same = FitPerformerPr.resolve_tag(
          prefix: "CXXCBC", title: "CXXCBC-1399: fix title typo", previous_title: "CXXCBC-1399: fix tpyo",
          event_action: "edited", github_output: edit_same_out, step_summary: edit_same_sum, out: io
        )
        check(failures, "edited unchanged ticket skips", rc_same.zero? && File.read(edit_same_out).include?("skip=true\n"))

        edit_new_out = File.join(dir, "edit_new_output")
        rc_new = FitPerformerPr.resolve_tag(
          prefix: "CXXCBC", title: "CXXCBC-1399: add ticket", previous_title: "add ticket",
          event_action: "edited", github_output: edit_new_out, out: io
        )
        check(failures, "edited added ticket builds", rc_new.zero? && File.read(edit_new_out).include?("skip=false\n"))

        check_error(failures, "write_outputs rejects newline") do
          FitPerformerPr.write_outputs(File.join(dir, "bad"), { "k" => "a\nb" })
        end
      end
    end

    def test_validation_and_tag(failures)
      io = StringIO.new
      digest = "a" * 64
      pinned = "ghcr.io/couchbase/cxx-fit-performer@sha256:#{digest}"

      check_error(failures, "reject non-ghcr image") { FitPerformerPr.match!("docker.io/foo/bar@sha256:#{digest}", PINNED_IMAGE, "image") }
      check_error(failures, "reject single-segment ghcr image") { FitPerformerPr.match!("ghcr.io/foo@sha256:#{digest}", PINNED_IMAGE, "image") }
      check_error(failures, "reject traversal ghcr image") { FitPerformerPr.match!("ghcr.io/a/../b@sha256:#{digest}", PINNED_IMAGE, "image") }
      check_error(failures, "reject unpinned image") { FitPerformerPr.match!("ghcr.io/couchbase/cxx-fit-performer:main", PINNED_IMAGE, "image") }
      check_error(failures, "reject dot repository") { FitPerformerPr.validate!("../..", REPOSITORY, "repository") }
      check_error(failures, "reject lowercase tag") { FitPerformerPr.validate!("cxxcbc-123", TICKET_TAG, "tag") }
      check_error(failures, "reject tag suffix") { FitPerformerPr.validate!("CXXCBC-123-extra", TICKET_TAG, "tag") }
      check_error(failures, "reject zero PR number") { FitPerformerPr.validate!("0", PR_NUMBER, "pr") }
      check_error(failures, "reject invalid SHA") { FitPerformerPr.validate!("not-a-sha", COMMIT_SHA, "sha") }

      Dir.mktmpdir("fit-performer-pr-tag") do |dir|
        out_file = File.join(dir, "output")
        sum_file = File.join(dir, "summary")
        calls = []
        mock = lambda { |argv, stdin_data: nil| calls << [argv, stdin_data]; ["", "", true] }
        rc = FitPerformerPr.tag_image(
          pinned: pinned, tag: "CXXCBC-1234",
          github_output: out_file, step_summary: sum_file, runner: mock, out: io
        )
        expected = [
          "docker", "buildx", "imagetools", "create", "--prefer-index=false",
          "--tag", "ghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234", pinned,
        ]
        check(failures, "tag_image exit 0", rc.zero?)
        check(failures, "tag_image docker command", calls == [[expected, nil]])
        check(failures, "tag_image output", File.read(out_file) == "image=ghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234\n")
        check(failures, "tag_image summary", File.read(sum_file).include?("ghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234"))

        fail_runner = lambda { |_, stdin_data: nil| ["stdout err", "", false] }
        check_error(failures, "tag_image raises on failure") do
          FitPerformerPr.tag_image(pinned: pinned, tag: "CXXCBC-1234", runner: fail_runner, out: io)
        end
      end
    end

    def test_comment_rendering(failures)
      body = FitPerformerPr.render_comment(
        image: "ghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234",
        commit_sha: "0123456789abcdef0123456789abcdef01234567",
        repository: "couchbase/couchbase-cxx-client",
        fit_workflow: "fit-test.yml"
      )
      check(failures, "comment starts with marker", body.start_with?("#{MARKER}\n"))
      check(failures, "comment includes short sha", body.include?("Published for `0123456789ab`:"))
      check(failures, "comment includes full image", body.include?("\nghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234\n"))
      check(failures, "comment includes short performer", body.include?("--performer cxx-fit-performer:CXXCBC-1234"))
      check(
        failures,
        "comment includes workflow link and performer_tag",
        body.include?(
          "[here](https://github.com/couchbase/couchbase-cxx-client/actions/workflows/fit-test.yml) " \
          "with `performer_tag: CXXCBC-1234`."
        )
      )
      check(failures, "comment includes 7-day note", body.include?("> [!NOTE]") && body.include?("7 days after the last push"))

      ruby_body = FitPerformerPr.render_comment(
        image: "ghcr.io/couchbase/ruby-fit-performer:RCBC-555",
        commit_sha: "fedcba9876543210",
        repository: "couchbase/couchbase-ruby-client",
        fit_workflow: "fit-tests.yml"
      )
      check(
        failures,
        "ruby comment parameterized",
        ruby_body.include?("--performer ruby-fit-performer:RCBC-555") &&
          ruby_body.include?("/actions/workflows/fit-tests.yml")
      )
    end

    def test_comment_upsert(failures)
      io = StringIO.new
      common = {
        image: "ghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234",
        pr_number: "99",
        commit_sha: "0123456789abcdef",
        repository: "couchbase/couchbase-cxx-client",
        fit_workflow: "fit-test.yml",
        out: io,
      }

      empty_calls = []
      empty_runner = lambda { |argv, stdin_data: nil| empty_calls << [argv, stdin_data]; [argv.include?("--slurp") ? "[[]]" : "{}", "", true] }
      check(failures, "upsert empty POST", FitPerformerPr.upsert_comment(**common, runner: empty_runner).zero? &&
                                           empty_calls[1][0].include?("POST"))

      spoof_calls = []
      spoof_runner = lambda do |argv, stdin_data: nil|
        spoof_calls << [argv, stdin_data]
        body = argv.include?("--slurp") ? JSON.generate([[{ "id" => 111, "user" => { "login" => "user" }, "body" => "#{MARKER}\nspoof" }]]) : "{}"
        [body, "", true]
      end
      check(failures, "upsert ignores non-bot marker", FitPerformerPr.upsert_comment(**common, runner: spoof_runner).zero? &&
                                                       spoof_calls[1][0].include?("POST"))

      patch_calls = []
      patch_runner = lambda do |argv, stdin_data: nil|
        patch_calls << [argv, stdin_data]
        pages = [
          [{ "id" => 10, "user" => { "login" => "reviewer" }, "body" => "LGTM" }],
          [{ "id" => 777, "user" => { "login" => DEFAULT_BOT_LOGIN }, "body" => "#{MARKER}\nold" }],
        ]
        [argv.include?("--slurp") ? JSON.generate(pages) : "{}", "", true]
      end
      rc_patch = FitPerformerPr.upsert_comment(**common, server_url: "https://ghe.example.com", runner: patch_runner)
      check(failures, "upsert paginated PATCH", rc_patch.zero? &&
                                                patch_calls[1][0].include?("PATCH") &&
                                                patch_calls[1][0].include?("--hostname") &&
                                                patch_calls[1][0].include?("/repos/couchbase/couchbase-cxx-client/issues/comments/777"))

      hash_runner = lambda { |_, stdin_data: nil| ['{"message":"Not Found"}', "", true] }
      check_error(failures, "upsert rejects JSON object response") do
        FitPerformerPr.upsert_comment(**common, runner: hash_runner)
      end

      test_stub_gh_executable(failures, io)
    end

    def test_stub_gh_executable(failures, io)
      Dir.mktmpdir("fit-performer-pr-gh") do |dir|
        log_file = File.join(dir, "gh.log")
        gh_stub = File.join(dir, "gh")
        File.write(gh_stub, <<~SH)
          #!/bin/sh
          printf 'ARGS:%s\\n' "$*" >> "#{log_file}"
          case "$*" in
            *--slurp*)
              printf '%s\\n' '[[{"id":505,"user":{"login":"github-actions[bot]"},"body":"<!-- pr-fit-performer -->\\nold"}]]'
              ;;
            *)
              cat > "#{File.join(dir, 'payload.json')}"
              ;;
          esac
        SH
        File.chmod(0o755, gh_stub)

        old_path = ENV.fetch("PATH", "")
        begin
          ENV["PATH"] = "#{dir}#{File::PATH_SEPARATOR}#{old_path}"
          rc = FitPerformerPr.upsert_comment(
            image: "ghcr.io/couchbase/php-fit-performer:PCBC-88",
            pr_number: "12",
            commit_sha: "1234567890abcdef",
            repository: "couchbase/couchbase-php-client",
            fit_workflow: "fit-test.yml",
            out: io
          )
          check(failures, "stub gh PATCH", rc.zero? && File.read(log_file).include?("PATCH /repos/couchbase/couchbase-php-client/issues/comments/505"))
          payload = JSON.parse(File.read(File.join(dir, "payload.json")))
          check(failures, "stub gh payload", payload["body"].include?("php-fit-performer:PCBC-88"))
        ensure
          ENV["PATH"] = old_path
        end
      end
    end

    def test_cli_and_errors(failures)
      io = StringIO.new
      rc = FitPerformerPr.run_resolve_tag(["--ticket-prefix", "CXXCBC", "--pr-title", "CXXCBC-7: ok"], env: {}, out: io)
      check(failures, "CLI resolve-tag", rc.zero?)

      calls = []
      mock = lambda { |argv, stdin_data: nil| calls << argv; [argv.include?("--slurp") ? "[[]]" : "{}", "", true] }
      rc_comment = FitPerformerPr.run_comment(
        ["--image", "ghcr.io/couchbase/cxx-fit-performer:CXXCBC-7", "--pr-number", "3",
         "--commit-sha", "abcdef1", "--repository", "couchbase/couchbase-cxx-client", "--fit-workflow", "fit-test.yml"],
        env: { "GITHUB_SERVER_URL" => "" }, runner: mock, out: io
      )
      check(failures, "CLI comment handles empty GITHUB_SERVER_URL", rc_comment.zero? && calls.size == 2)

      check_error(failures, "missing binary raises Error") do
        FitPerformerPr.default_runner.call(["definitely-nonexistent-binary-fit-pr-test"])
      end
    end

    def run
      failures = []
      test_ticket_extraction(failures)
      test_resolve_tag(failures)
      test_validation_and_tag(failures)
      test_comment_rendering(failures)
      test_comment_upsert(failures)
      test_cli_and_errors(failures)
      puts failures.empty? ? "ok" : "#{failures.size} failures"
      failures.empty? ? 0 : 1
    end
  end

  def main(argv)
    return SelfTest.run if argv == ["--self-test"]

    cmd = argv.shift
    case cmd
    when "resolve-tag" then run_resolve_tag(argv)
    when "tag" then run_tag(argv)
    when "comment" then run_comment(argv)
    else
      raise Error, "usage: bin/fit-performer-pr.rb {resolve-tag | tag | comment | --self-test}"
    end
  rescue OptionParser::ParseError, Error => e
    warn e.message
    1
  end
end

exit FitPerformerPr.main(ARGV) if $PROGRAM_NAME == __FILE__
