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
#   bin/fit-performer-pr.rb prepare META_DIR [OPTIONS]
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
  ARTIFACT_BYTE_LIMIT = 4096
  TRUSTED_FORK_ASSOCIATIONS = %w[OWNER MEMBER].freeze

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

  DEFAULT_RUNNER = lambda do |argv, stdin_data: nil|
    out, err, status = Open3.capture3(*argv, **({ stdin_data: stdin_data }.compact))
    [out, err, status.success?]
  rescue Errno::ENOENT => e
    raise Error, "required command not found: #{e.message}"
  end

  module_function

  # Returns a stripped non-empty String, or nil when absent, blank, or not a String.
  def presence(value)
    return nil unless value.is_a?(String)

    stripped = value.strip
    stripped.empty? ? nil : stripped
  end

  def validate!(value, pattern, label)
    text = presence(value)
    raise Error, "invalid #{label}: #{value.inspect}" unless text && pattern.match?(text)

    text
  end

  def validate_server_url!(url)
    text = presence(url) or raise Error, "invalid server URL: #{url.inspect}"
    validate!(text.sub(%r{/+\z}, ""), SERVER_URL, "server URL")
  end

  def run_cmd(runner, argv, stdin_data: nil)
    stdout, stderr, ok = runner.call(argv, stdin_data: stdin_data)
    return stdout if ok

    detail = presence(stderr) || presence(stdout) || "no output"
    raise Error, "#{argv.first(4).join(' ')} failed: #{detail}"
  end

  def gh_api_prefix(server_url)
    host = URI.parse(server_url).host
    host && host != "github.com" ? ["gh", "api", "--hostname", host] : ["gh", "api"]
  end

  # Reads an untrusted artifact file without following symlinks and scrubs invalid UTF-8 bytes.
  def read_artifact_file(dir, name, max_bytes: ARTIFACT_BYTE_LIMIT)
    path = File.join(dir, name)
    stat = File.lstat(path)
    return nil unless stat.file?
    return "" if stat.zero?

    flags = File::RDONLY | File::BINARY
    flags |= File::NOFOLLOW if defined?(File::NOFOLLOW)
    raw = File.open(path, flags) { |f| f.read(max_bytes) }
    return "" if raw.nil?

    raw.force_encoding(Encoding::UTF_8).scrub
  rescue Errno::ENOENT, Errno::ENOTDIR, Errno::ELOOP
    nil
  end

  def extract_ticket(text, prefix)
    valid_prefix = validate!(prefix, TICKET_PREFIX, "ticket prefix")
    return nil unless text.is_a?(String)

    match = text.match(/(?<![A-Za-z0-9])#{Regexp.escape(valid_prefix)}-([0-9]+)(?![A-Za-z0-9])/i)
    match && "#{valid_prefix}-#{match[1]}"
  end

  def resolve_ticket(prefix:, title: nil, branch: nil)
    valid_prefix = validate!(prefix, TICKET_PREFIX, "ticket prefix")
    extract_ticket(title, valid_prefix) || extract_ticket(branch, valid_prefix)
  end

  def write_outputs(path, pairs)
    target = presence(path)
    return unless target

    File.open(target, "a") do |f|
      pairs.each do |key, value|
        raise Error, "output value for #{key} must be a String" unless value.is_a?(String)
        raise Error, "output value for #{key} contains a newline" if value.match?(/[\r\n]/)

        f.puts("#{key}=#{value}")
      end
    end
  end

  def append_summary(path, line)
    target = presence(path)
    return unless target

    File.open(target, "a") { |f| f.puts(line) }
  end

  def skip_build(reason, outputs: {}, github_output: nil, step_summary: nil, out: $stdout)
    out.puts("Skipping FIT performer image build: #{reason}")
    write_outputs(github_output, outputs.merge("skip" => "true", "tag" => ""))
    append_summary(step_summary, "Skipped FIT performer image build: #{reason}.")
    0
  end

  def resolve_tag(prefix:, title: nil, branch: nil, pr_number: nil, commit_sha: nil,
                  event_action: nil, previous_title: nil,
                  github_output: nil, step_summary: nil, out: $stdout)
    valid_prefix = validate!(prefix, TICKET_PREFIX, "ticket prefix")
    outputs = {}
    if (pr = presence(pr_number))
      outputs["pr-number"] = validate!(pr, PR_NUMBER, "pull request number")
    end
    if (sha = presence(commit_sha))
      outputs["commit-sha"] = validate!(sha, COMMIT_SHA, "commit SHA").downcase
    end

    tag = resolve_ticket(prefix: valid_prefix, title: title, branch: branch)
    skip_reason = if tag.nil?
                    "no `#{valid_prefix}-<digits>` ticket key found in PR title or branch name"
                  elsif event_action == "edited" && (prev = presence(previous_title)) &&
                        resolve_ticket(prefix: valid_prefix, title: prev, branch: branch) == tag
                    "PR title edit did not change resolved ticket tag `#{tag}`"
                  end

    if skip_reason
      return skip_build(skip_reason, outputs: outputs, github_output: github_output,
                                     step_summary: step_summary, out: out)
    end

    out.puts("Resolved FIT performer tag: #{tag}")
    write_outputs(github_output, outputs.merge("skip" => "false", "tag" => tag))
    0
  end

  def fetch_pull_request(repository:, pr_number:, server_url:, runner:)
    stdout = run_cmd(runner, [*gh_api_prefix(server_url), "/repos/#{repository}/pulls/#{pr_number}"])
    parsed = JSON.parse(stdout)
    raise Error, "expected JSON object for pull request, got #{parsed.class}" unless parsed.is_a?(Hash)

    parsed
  rescue JSON::ParserError => e
    raise Error, "failed to parse GitHub pull request JSON: #{e.message}"
  end

  def trusted_pull_request?(pr:, repository:, actor:, triggering_actor:)
    return true if pr.dig("head", "repo", "full_name") == repository

    author = presence(pr.dig("user", "login"))
    return false unless author

    TRUSTED_FORK_ASSOCIATIONS.include?(pr["author_association"]) &&
      pr.dig("head", "repo", "owner", "login") == author &&
      presence(actor) == author &&
      presence(triggering_actor) == author
  end

  def pr_skip_reason(pr:, pr_number:, repository:, head_sha:, head_repo:, head_branch:, actor:, triggering_actor:)
    return "PR ##{pr_number} is not open" unless pr["state"] == "open"

    actual_sha = presence(pr.dig("head", "sha"))
    return "PR ##{pr_number} head moved past #{head_sha[0, SHORT_SHA_LENGTH]}" unless actual_sha && actual_sha.downcase == head_sha

    unless pr.dig("head", "repo", "full_name") == head_repo && pr.dig("head", "ref") == head_branch
      return "PR ##{pr_number} head repository or branch does not match triggering run"
    end

    return if trusted_pull_request?(pr: pr, repository: repository, actor: actor, triggering_actor: triggering_actor)

    "PR ##{pr_number} is from an untrusted fork or actor"
  end

  # Verifies a workflow_run artifact against live GitHub PR state and trust policy before resolving the ticket tag.
  def prepare_workflow_run(meta_dir:, prefix:, repository:, head_sha:, head_repo:, head_branch:,
                           actor:, triggering_actor:,
                           server_url: DEFAULT_SERVER_URL, github_output: nil, step_summary: nil,
                           runner: DEFAULT_RUNNER, out: $stdout)
    valid_prefix = validate!(prefix, TICKET_PREFIX, "ticket prefix")
    valid_repo = validate!(repository, REPOSITORY, "repository")
    valid_sha = validate!(head_sha, COMMIT_SHA, "head SHA").downcase
    valid_server = validate_server_url!(server_url)
    skip = ->(reason) { skip_build(reason, github_output: github_output, step_summary: step_summary, out: out) }

    expected_repo = presence(head_repo)
    expected_branch = presence(head_branch)
    return skip.call("triggering workflow run has no head repository or branch") unless expected_repo && expected_branch

    pr_number = presence(read_artifact_file(meta_dir, "pr-number", max_bytes: 32))
    return skip.call("missing or malformed pr-number metadata artifact") unless pr_number && pr_number.match?(PR_NUMBER)

    pr = fetch_pull_request(repository: valid_repo, pr_number: pr_number, server_url: valid_server, runner: runner)
    reason = pr_skip_reason(
      pr: pr, pr_number: pr_number, repository: valid_repo,
      head_sha: valid_sha, head_repo: expected_repo, head_branch: expected_branch,
      actor: actor, triggering_actor: triggering_actor
    )
    return skip.call(reason) if reason

    resolve_tag(
      prefix: valid_prefix,
      title: pr["title"],
      branch: pr.dig("head", "ref"),
      pr_number: pr_number,
      commit_sha: valid_sha,
      event_action: presence(read_artifact_file(meta_dir, "event-action", max_bytes: 64)),
      previous_title: read_artifact_file(meta_dir, "previous-title"),
      github_output: github_output,
      step_summary: step_summary,
      out: out
    )
  end

  def tag_image(pinned:, tag:, github_output: nil, step_summary: nil, runner: DEFAULT_RUNNER, out: $stdout)
    ref = validate!(pinned, PINNED_IMAGE, "pinned ghcr.io image")
    repo = PINNED_IMAGE.match(ref)[:name]
    tagged = "#{repo}:#{validate!(tag, TICKET_TAG, 'ticket tag')}"

    # --prefer-index=false points the new tag at the existing manifest digest.
    run_cmd(runner, ["docker", "buildx", "imagetools", "create", "--prefer-index=false", "--tag", tagged, ref])
    out.puts("Tagged #{tagged} -> #{ref}")
    write_outputs(github_output, { "image" => tagged })
    append_summary(step_summary, "🔖 `#{tagged}`")
    0
  end

  def render_comment(image:, commit_sha:, repository:, fit_workflow:, server_url: DEFAULT_SERVER_URL)
    ref = validate!(image, TAGGED_IMAGE, "ticket-tagged ghcr.io image")
    parts = TAGGED_IMAGE.match(ref)
    short_sha = validate!(commit_sha, COMMIT_SHA, "commit SHA").downcase[0, SHORT_SHA_LENGTH]
    valid_repo = validate!(repository, REPOSITORY, "repository")
    valid_workflow = validate!(fit_workflow, WORKFLOW_FILE, "workflow file")
    valid_server = validate_server_url!(server_url)

    performer = "#{parts[:package]}:#{parts[:tag]}"
    workflow_url = "#{valid_server}/#{valid_repo}/actions/workflows/#{valid_workflow}"

    <<~MARKDOWN
      #{MARKER}
      ### FIT performer image

      Published for `#{short_sha}`:
      ```sh
      #{ref}
      ```

      Run FIT locally against this PR:

      ```sh
      fit run preset <preset-name> --performer #{performer}
      ```

      Or run it from the workflow [here](#{workflow_url}) with `performer_tag: #{parts[:tag]}`.

      > [!NOTE]
      > _Each push to this PR replaces the image and edits this comment. The image is deleted 7 days after the last push._
    MARKDOWN
  end

  def marker_comment?(comment, bot_login:)
    return false unless comment.is_a?(Hash)

    body = comment["body"]
    return false unless body.is_a?(String)

    first_line = body.lines.first
    return false unless first_line && first_line.chomp == MARKER

    login = presence(bot_login)
    login.nil? || comment.dig("user", "login") == login
  end

  def find_existing_comment_id(repository:, pr_number:, server_url:, bot_login:, runner:)
    path = "/repos/#{repository}/issues/#{pr_number}/comments?per_page=100"
    parsed = JSON.parse(run_cmd(runner, [*gh_api_prefix(server_url), "--paginate", "--slurp", path]))
    raise Error, "expected JSON array of comments, got #{parsed.class}" unless parsed.is_a?(Array)

    comments = parsed.first.is_a?(Array) ? parsed.flatten(1) : parsed
    existing = comments.reverse_each.find { |c| marker_comment?(c, bot_login: bot_login) }
    return nil unless existing

    id = existing["id"]
    raise Error, "existing comment has invalid id: #{id.inspect}" unless id.is_a?(Integer) && id.positive?

    id
  rescue JSON::ParserError => e
    raise Error, "failed to parse GitHub comments JSON: #{e.message}"
  end

  def upsert_comment(image:, pr_number:, commit_sha:, repository:, fit_workflow:,
                     server_url: DEFAULT_SERVER_URL, bot_login: DEFAULT_BOT_LOGIN,
                     runner: DEFAULT_RUNNER, out: $stdout)
    valid_pr = validate!(pr_number, PR_NUMBER, "pull request number")
    valid_repo = validate!(repository, REPOSITORY, "repository")
    valid_server = validate_server_url!(server_url)
    body = render_comment(
      image: image, commit_sha: commit_sha, repository: valid_repo,
      fit_workflow: fit_workflow, server_url: valid_server
    )

    comment_id = find_existing_comment_id(
      repository: valid_repo, pr_number: valid_pr, server_url: valid_server,
      bot_login: bot_login, runner: runner
    )

    method, path, verb = if comment_id
                           ["PATCH", "/repos/#{valid_repo}/issues/comments/#{comment_id}", "Updated comment #{comment_id}"]
                         else
                           ["POST", "/repos/#{valid_repo}/issues/#{valid_pr}/comments", "Created comment"]
                         end
    run_cmd(runner, [*gh_api_prefix(valid_server), "-X", method, path, "--input", "-", "--silent"],
            stdin_data: JSON.generate({ "body" => body }))
    out.puts("#{verb} on PR ##{valid_pr}")
    0
  end

  def parse_options(argv, env, banner, specs)
    opts = {}
    OptionParser.new do |parser|
      parser.banner = banner
      specs.each do |key, flag, env_key, default, desc|
        val = env.fetch(env_key, nil)
        opts[key] = default && (val.nil? || val.empty?) ? default : val
        parser.on(flag, desc) { |v| opts[key] = v }
      end
    end.parse!(argv)
    opts
  end

  def run_prepare(argv, env: ENV, runner: DEFAULT_RUNNER, out: $stdout)
    banner = "usage: bin/fit-performer-pr.rb prepare META_DIR [OPTIONS]"
    opts = parse_options(argv, env, banner, [
      [:prefix, "--ticket-prefix PREFIX", "TICKET_PREFIX", nil, "Jira project key prefix"],
      [:repository, "--repository OWNER/REPO", "GITHUB_REPOSITORY", nil, "GitHub repository"],
      [:head_sha, "--head-sha SHA", "HEAD_SHA", nil, "Expected PR head commit SHA"],
      [:head_repo, "--head-repo OWNER/REPO", "HEAD_REPO", nil, "Expected PR head repository"],
      [:head_branch, "--head-branch BRANCH", "HEAD_BRANCH", nil, "Expected PR head branch"],
      [:actor, "--actor LOGIN", "RUN_ACTOR", nil, "Actor login from workflow_run"],
      [:triggering_actor, "--triggering-actor LOGIN", "TRIGGERING_ACTOR", nil, "Triggering actor login"],
      [:server_url, "--server-url URL", "GITHUB_SERVER_URL", DEFAULT_SERVER_URL, "GitHub server URL"],
      [:github_output, "--github-output PATH", "GITHUB_OUTPUT", nil, "Path to GITHUB_OUTPUT"],
      [:step_summary, "--step-summary PATH", "GITHUB_STEP_SUMMARY", nil, "Path to GITHUB_STEP_SUMMARY"],
    ])
    raise Error, banner unless argv.size == 1

    prepare_workflow_run(meta_dir: argv[0], **opts, runner: runner, out: out)
  end

  def run_resolve_tag(argv, env: ENV, out: $stdout)
    opts = parse_options(argv, env, "usage: bin/fit-performer-pr.rb resolve-tag [OPTIONS]", [
      [:prefix, "--ticket-prefix PREFIX", "TICKET_PREFIX", nil, "Jira project key prefix"],
      [:title, "--pr-title TITLE", "PR_TITLE", nil, "Pull request title"],
      [:branch, "--branch-name BRANCH", "BRANCH_NAME", nil, "Pull request head branch name"],
      [:pr_number, "--pr-number N", "PR_NUMBER", nil, "Pull request number"],
      [:commit_sha, "--commit-sha SHA", "COMMIT_SHA", nil, "Pull request head commit SHA"],
      [:event_action, "--event-action ACTION", "EVENT_ACTION", nil, "GitHub pull_request action"],
      [:previous_title, "--previous-title TITLE", "PREVIOUS_PR_TITLE", nil, "Previous PR title on edited events"],
      [:github_output, "--github-output PATH", "GITHUB_OUTPUT", nil, "Path to GITHUB_OUTPUT"],
      [:step_summary, "--step-summary PATH", "GITHUB_STEP_SUMMARY", nil, "Path to GITHUB_STEP_SUMMARY"],
    ])
    raise Error, "unexpected arguments: #{argv.join(' ')}" unless argv.empty?

    resolve_tag(**opts, out: out)
  end

  def run_tag(argv, env: ENV, runner: DEFAULT_RUNNER, out: $stdout)
    opts = parse_options(argv, env, "usage: bin/fit-performer-pr.rb tag [OPTIONS]", [
      [:pinned, "--pinned-image IMAGE@DIGEST", "PINNED_IMAGE", nil, "Pinned ghcr.io image digest"],
      [:tag, "--tag TAG", "TICKET_TAG", nil, "Validated Jira ticket tag"],
      [:github_output, "--github-output PATH", "GITHUB_OUTPUT", nil, "Path to GITHUB_OUTPUT"],
      [:step_summary, "--step-summary PATH", "GITHUB_STEP_SUMMARY", nil, "Path to GITHUB_STEP_SUMMARY"],
    ])
    raise Error, "unexpected arguments: #{argv.join(' ')}" unless argv.empty?

    tag_image(**opts, runner: runner, out: out)
  end

  def run_comment(argv, env: ENV, runner: DEFAULT_RUNNER, out: $stdout)
    opts = parse_options(argv, env, "usage: bin/fit-performer-pr.rb comment [OPTIONS]", [
      [:image, "--image IMAGE", "IMAGE", nil, "Full tagged image URI (ghcr.io/...:<TAG>)"],
      [:pr_number, "--pr-number N", "PR_NUMBER", nil, "Pull request number"],
      [:commit_sha, "--commit-sha SHA", "COMMIT_SHA", nil, "Pull request head commit SHA"],
      [:repository, "--repository OWNER/REPO", "GITHUB_REPOSITORY", nil, "GitHub repository"],
      [:fit_workflow, "--fit-workflow FILE", "FIT_WORKFLOW", nil, "FIT workflow filename"],
      [:server_url, "--server-url URL", "GITHUB_SERVER_URL", DEFAULT_SERVER_URL, "GitHub server URL"],
      [:bot_login, "--bot-login LOGIN", "BOT_LOGIN", nil, "Comment author login filter"],
    ])
    opts[:bot_login] = DEFAULT_BOT_LOGIN if opts[:bot_login].nil?
    raise Error, "unexpected arguments: #{argv.join(' ')}" unless argv.empty?

    upsert_comment(**opts, runner: runner, out: out)
  end

  class SelfTest
    def initialize
      @failures = []
      @io = StringIO.new
    end

    def run
      test_ticket_extraction
      test_resolve_tag
      test_prepare_workflow_run
      test_validation_and_tag
      test_comment_rendering
      test_comment_upsert
      test_cli_and_errors
      puts @failures.empty? ? "ok" : "#{@failures.size} failures"
      @failures.empty? ? 0 : 1
    end

    private

    def assert(name, cond)
      return if cond

      warn "FAIL: #{name}"
      @failures << name
    end

    def assert_error(name)
      yield
      assert(name, false)
    rescue Error
      assert(name, true)
    end

    def sample_pr(overrides = {})
      {
        "state" => "open",
        "title" => "CXXCBC-1407: publish PR FIT performer",
        "author_association" => "MEMBER",
        "user" => { "login" => "avsej" },
        "head" => {
          "sha" => "0123456789abcdef0123456789abcdef01234567",
          "ref" => "fix-branch",
          "repo" => { "full_name" => "avsej/couchbase-cxx-client", "owner" => { "login" => "avsej" } },
        },
      }.merge(overrides)
    end

    def test_ticket_extraction
      {
        ["CXXCBC", "CXXCBC-1234: implement feature"] => "CXXCBC-1234",
        ["CXXCBC", "[cxxcbc-42] lowercase title"] => "CXXCBC-42",
        ["CXXCBC", "Fix crash (CxxCbc-900)"] => "CXXCBC-900",
        ["CXXCBC", "CXXCBC-100 and CXXCBC-200: multiple"] => "CXXCBC-100",
        ["CXXCBC", "docs: update README"] => nil,
        ["CXXCBC", "NCBC-4484: wrong project key"] => nil,
        ["CXXCBC", "MYCXXCBC-123: partial prefix"] => nil,
        ["CXXCBC", "CXXCBC-123abc: trailing letters"] => nil,
        ["CXXCBC", "CXXCBC-: missing digits"] => nil,
        ["RCBC", "RCBC-555: Ruby ticket"] => "RCBC-555",
        ["PCBC", "pcbc-77: PHP ticket"] => "PCBC-77",
      }.each do |(prefix, title), expected|
        assert("title #{prefix}/#{title}", FitPerformerPr.extract_ticket(title, prefix) == expected)
      end

      {
        ["CXXCBC", "chore: no ticket", "30-CXXCBC-915-fit-performer-caps"] => "CXXCBC-915",
        ["CXXCBC", "fix build", "avsej/cxxcbc-1234"] => "CXXCBC-1234",
        ["CXXCBC", "fix build", "feature_cxxcbc-77_retry"] => "CXXCBC-77",
        ["CXXCBC", "NCBC-4484: wrong key", "avsej/cxxcbc-88-fix"] => "CXXCBC-88",
        ["CXXCBC", "CXXCBC-10: title wins", "avsej/cxxcbc-20-branch"] => "CXXCBC-10",
        ["CXXCBC", "chore: docs", "main"] => nil,
      }.each do |(prefix, title, branch), expected|
        assert("resolve #{title}/#{branch}", FitPerformerPr.resolve_ticket(prefix: prefix, title: title, branch: branch) == expected)
      end
    end

    def test_resolve_tag
      Dir.mktmpdir("fit-performer-pr-test") do |dir|
        out_file = File.join(dir, "output")
        sum_file = File.join(dir, "summary")
        rc = FitPerformerPr.resolve_tag(
          prefix: "CXXCBC", title: "CXXCBC-1399: add PR image", branch: "main",
          pr_number: "42", commit_sha: "ABCDEF0123456789abcdef0123456789abcdef01",
          github_output: out_file, step_summary: sum_file, out: @io
        )
        out_text = File.read(out_file)
        assert("resolve_tag matched", rc.zero? && out_text.include?("skip=false\n") &&
                                      out_text.include?("tag=CXXCBC-1399\n") &&
                                      out_text.include?("pr-number=42\n") &&
                                      out_text.include?("commit-sha=abcdef0123456789abcdef0123456789abcdef01\n") &&
                                      !File.exist?(sum_file))

        skip_out = File.join(dir, "skip_output")
        skip_sum = File.join(dir, "skip_summary")
        rc_skip = FitPerformerPr.resolve_tag(
          prefix: "CXXCBC", title: "docs: fix typo", branch: "avsej/typo",
          pr_number: "  ", commit_sha: " ", github_output: skip_out, step_summary: skip_sum, out: @io
        )
        assert("resolve_tag skipped", rc_skip.zero? && File.read(skip_out).include?("skip=true\n") &&
                                      File.read(skip_sum).include?("CXXCBC-<digits>"))

        edit_same = File.join(dir, "edit_same")
        rc_same = FitPerformerPr.resolve_tag(
          prefix: "CXXCBC", title: "CXXCBC-1399: fix typo", previous_title: "CXXCBC-1399: fix tpyo",
          event_action: "edited", github_output: edit_same, out: @io
        )
        assert("edited unchanged ticket skips", rc_same.zero? && File.read(edit_same).include?("skip=true\n"))

        edit_new = File.join(dir, "edit_new")
        rc_new = FitPerformerPr.resolve_tag(
          prefix: "CXXCBC", title: "CXXCBC-1399: add ticket", previous_title: "add ticket",
          event_action: "edited", github_output: edit_new, out: @io
        )
        assert("edited added ticket builds", rc_new.zero? && File.read(edit_new).include?("skip=false\n"))

        assert_error("write_outputs rejects newline") { FitPerformerPr.write_outputs(File.join(dir, "bad"), { "k" => "a\nb" }) }
      end
    end

    def test_prepare_workflow_run
      same_repo_head = sample_pr["head"].merge("repo" => { "full_name" => "couchbase/couchbase-cxx-client", "owner" => { "login" => "couchbase" } })
      shared_fork_head = sample_pr["head"].merge("repo" => { "full_name" => "shared/couchbase-cxx-client", "owner" => { "login" => "shared" } })

      cases = [
        ["member personal fork", {}, { "pr-number" => "1407\n" }, {}, false],
        ["empty previous-title", {}, { "pr-number" => "1407\n", "event-action" => "synchronize\n", "previous-title" => "" }, {}, false],
        ["empty pr-number", {}, { "pr-number" => "" }, {}, true],
        ["owner personal fork", { "author_association" => "OWNER" }, { "pr-number" => "1407\n" }, {}, false],
        ["same-repo PR", { "author_association" => "CONTRIBUTOR", "head" => same_repo_head }, { "pr-number" => "1407\n" },
         { head_repo: "couchbase/couchbase-cxx-client", actor: "anyone", triggering_actor: "anyone" }, false],
        ["non-personal fork", { "head" => shared_fork_head }, { "pr-number" => "1407\n" }, { head_repo: "shared/couchbase-cxx-client" }, true],
        ["collaborator fork", { "author_association" => "COLLABORATOR" }, { "pr-number" => "1407\n" }, {}, true],
        ["mismatched actor", {}, { "pr-number" => "1407\n" }, { actor: "other" }, true],
        ["mismatched triggering_actor", {}, { "pr-number" => "1407\n" }, { triggering_actor: "other" }, true],
        ["superseded SHA", {}, { "pr-number" => "1407\n" }, { head_sha: "fedcba9876543210" }, true],
        ["mismatched head repo", {}, { "pr-number" => "1407\n" }, { head_repo: "evil/couchbase-cxx-client" }, true],
        ["mismatched head branch", {}, { "pr-number" => "1407\n" }, { head_branch: "other-branch" }, true],
        ["empty head repo", {}, { "pr-number" => "1407\n" }, { head_repo: "" }, true],
        ["closed PR", { "state" => "closed" }, { "pr-number" => "1407\n" }, {}, true],
        ["malformed pr-number", {}, { "pr-number" => "abc\n" }, {}, true],
        ["invalid/truncated UTF-8 artifact", {},
         { "pr-number" => "1407\n", "event-action" => "edited\n", "previous-title" => "CXXCBC-1407 \xFF\xFE #{'é' * 3000}".b }, {}, true],
      ]

      Dir.mktmpdir("fit-performer-pr-prepare") do |dir|
        cases.each_with_index do |(name, pr_overrides, meta_files, call_overrides, expect_skip), idx|
          meta_dir = File.join(dir, "case_#{idx}")
          Dir.mkdir(meta_dir)
          meta_files.each { |k, v| File.binwrite(File.join(meta_dir, k), v) }
          out_file = File.join(dir, "case_#{idx}.out")
          runner = ->(_, stdin_data: nil) { [JSON.generate(sample_pr(pr_overrides)), "", true] }
          rc = FitPerformerPr.prepare_workflow_run(
            meta_dir: meta_dir, prefix: "CXXCBC", repository: "couchbase/couchbase-cxx-client",
            head_sha: "0123456789abcdef0123456789abcdef01234567", head_repo: "avsej/couchbase-cxx-client",
            head_branch: "fix-branch", actor: "avsej", triggering_actor: "avsej",
            github_output: out_file, runner: runner, out: @io, **call_overrides
          )
          assert("prepare #{name}", rc.zero? && File.read(out_file).include?("skip=#{expect_skip}\n"))
        end

        symlink_dir = File.join(dir, "symlink")
        Dir.mkdir(symlink_dir)
        target = File.join(dir, "secret")
        File.write(target, "1407\n")
        File.symlink(target, File.join(symlink_dir, "pr-number"))
        sym_out = File.join(dir, "symlink.out")
        rc_sym = FitPerformerPr.prepare_workflow_run(
          meta_dir: symlink_dir, prefix: "CXXCBC", repository: "couchbase/couchbase-cxx-client",
          head_sha: "0123456789abcdef", head_repo: "avsej/couchbase-cxx-client", head_branch: "fix-branch",
          actor: "avsej", triggering_actor: "avsej", github_output: sym_out,
          runner: ->(_, stdin_data: nil) { raise "should not invoke gh" }, out: @io
        )
        assert("prepare ignores symlinks", rc_sym.zero? && File.read(sym_out).include?("skip=true\n"))
      end
    end

    def test_validation_and_tag
      digest = "a" * 64
      pinned = "ghcr.io/couchbase/cxx-fit-performer@sha256:#{digest}"

      [
        ["non-ghcr image", "docker.io/foo/bar@sha256:#{digest}", PINNED_IMAGE],
        ["single-segment image", "ghcr.io/foo@sha256:#{digest}", PINNED_IMAGE],
        ["traversal image", "ghcr.io/a/../b@sha256:#{digest}", PINNED_IMAGE],
        ["unpinned image", "ghcr.io/couchbase/cxx-fit-performer:main", PINNED_IMAGE],
        ["dot repository", "../..", REPOSITORY],
        ["lowercase tag", "cxxcbc-123", TICKET_TAG],
        ["tag suffix", "CXXCBC-123-extra", TICKET_TAG],
        ["zero PR number", "0", PR_NUMBER],
        ["non-string PR number", 42, PR_NUMBER],
        ["nil PR number", nil, PR_NUMBER],
        ["invalid SHA", "not-a-sha", COMMIT_SHA],
      ].each do |label, val, pat|
        assert_error("reject #{label}") { FitPerformerPr.validate!(val, pat, label) }
      end

      Dir.mktmpdir("fit-performer-pr-tag") do |dir|
        out_file = File.join(dir, "output")
        sum_file = File.join(dir, "summary")
        calls = []
        mock = ->(argv, stdin_data: nil) { calls << [argv, stdin_data]; ["", "", true] }
        rc = FitPerformerPr.tag_image(
          pinned: pinned, tag: "CXXCBC-1234",
          github_output: out_file, step_summary: sum_file, runner: mock, out: @io
        )
        expected = [
          "docker", "buildx", "imagetools", "create", "--prefer-index=false",
          "--tag", "ghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234", pinned,
        ]
        assert("tag_image", rc.zero? && calls == [[expected, nil]] &&
                            File.read(out_file) == "image=ghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234\n" &&
                            File.read(sum_file).include?("ghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234"))

        assert_error("tag_image failure") do
          FitPerformerPr.tag_image(pinned: pinned, tag: "CXXCBC-1234", runner: ->(_, stdin_data: nil) { ["err", "", false] }, out: @io)
        end
      end
    end

    def test_comment_rendering
      body = FitPerformerPr.render_comment(
        image: "ghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234",
        commit_sha: "0123456789abcdef0123456789abcdef01234567",
        repository: "couchbase/couchbase-cxx-client",
        fit_workflow: "fit-test.yml"
      )
      assert("comment marker", body.start_with?("#{MARKER}\n"))
      assert("comment short sha", body.include?("Published for `0123456789ab`:"))
      assert("comment full image", body.include?("\nghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234\n"))
      assert("comment performer", body.include?("--performer cxx-fit-performer:CXXCBC-1234"))
      assert("comment workflow link",
             body.include?("[here](https://github.com/couchbase/couchbase-cxx-client/actions/workflows/fit-test.yml) with `performer_tag: CXXCBC-1234`."))
      assert("comment retention note", body.include?("> [!NOTE]") && body.include?("7 days after the last push"))

      ruby_body = FitPerformerPr.render_comment(
        image: "ghcr.io/couchbase/ruby-fit-performer:RCBC-555",
        commit_sha: "fedcba9876543210",
        repository: "couchbase/couchbase-ruby-client",
        fit_workflow: "fit-tests.yml"
      )
      assert("ruby comment parameterized",
             ruby_body.include?("--performer ruby-fit-performer:RCBC-555") && ruby_body.include?("/actions/workflows/fit-tests.yml"))
    end

    def test_comment_upsert
      common = {
        image: "ghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234",
        pr_number: "99",
        commit_sha: "0123456789abcdef",
        repository: "couchbase/couchbase-cxx-client",
        fit_workflow: "fit-test.yml",
        out: @io,
      }

      empty_calls = []
      empty_runner = ->(argv, stdin_data: nil) { empty_calls << argv; [argv.include?("--slurp") ? "[[]]" : "{}", "", true] }
      assert("upsert empty POST", FitPerformerPr.upsert_comment(**common, runner: empty_runner).zero? && empty_calls[1].include?("POST"))

      spoof_calls = []
      spoof_json = JSON.generate([[{ "id" => 111, "user" => { "login" => "user" }, "body" => "#{MARKER}\nspoof" }]])
      spoof_runner = ->(argv, stdin_data: nil) { spoof_calls << argv; [argv.include?("--slurp") ? spoof_json : "{}", "", true] }
      assert("upsert ignores non-bot marker",
             FitPerformerPr.upsert_comment(**common, runner: spoof_runner).zero? && spoof_calls[1].include?("POST"))

      patch_calls = []
      pages = [
        [{ "id" => 10, "user" => { "login" => "reviewer" }, "body" => "LGTM" }],
        [{ "id" => 777, "user" => { "login" => DEFAULT_BOT_LOGIN }, "body" => "#{MARKER}\nold" }],
      ]
      patch_runner = ->(argv, stdin_data: nil) { patch_calls << argv; [argv.include?("--slurp") ? JSON.generate(pages) : "{}", "", true] }
      rc_patch = FitPerformerPr.upsert_comment(**common, server_url: "https://ghe.example.com", runner: patch_runner)
      assert("upsert paginated PATCH",
             rc_patch.zero? && patch_calls[1].include?("PATCH") && patch_calls[1].include?("--hostname") &&
             patch_calls[1].include?("/repos/couchbase/couchbase-cxx-client/issues/comments/777"))

      assert_error("upsert rejects JSON object") do
        FitPerformerPr.upsert_comment(**common, runner: ->(_, stdin_data: nil) { ['{"message":"Not Found"}', "", true] })
      end

      test_stub_gh_executable
    end

    def test_stub_gh_executable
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
            pr_number: "12", commit_sha: "1234567890abcdef",
            repository: "couchbase/couchbase-php-client", fit_workflow: "fit-test.yml", out: @io
          )
          assert("stub gh PATCH", rc.zero? && File.read(log_file).include?("PATCH /repos/couchbase/couchbase-php-client/issues/comments/505"))
          assert("stub gh payload", JSON.parse(File.read(File.join(dir, "payload.json")))["body"].include?("php-fit-performer:PCBC-88"))
        ensure
          ENV["PATH"] = old_path
        end
      end
    end

    def test_cli_and_errors
      assert("CLI resolve-tag",
             FitPerformerPr.run_resolve_tag(["--ticket-prefix", "CXXCBC", "--pr-title", "CXXCBC-7: ok"], env: {}, out: @io).zero?)

      Dir.mktmpdir("fit-performer-pr-cli") do |dir|
        File.write(File.join(dir, "pr-number"), "1407\n")
        rc_prep = FitPerformerPr.run_prepare(
          [dir],
          env: {
            "TICKET_PREFIX" => "CXXCBC", "GITHUB_REPOSITORY" => "couchbase/couchbase-cxx-client",
            "HEAD_SHA" => "0123456789abcdef0123456789abcdef01234567", "HEAD_REPO" => "avsej/couchbase-cxx-client",
            "HEAD_BRANCH" => "fix-branch", "RUN_ACTOR" => "avsej", "TRIGGERING_ACTOR" => "avsej",
          },
          runner: ->(_, stdin_data: nil) { [JSON.generate(sample_pr), "", true] }, out: @io
        )
        assert("CLI prepare", rc_prep.zero?)
      end

      calls = []
      mock = ->(argv, stdin_data: nil) { calls << argv; [argv.include?("--slurp") ? "[[]]" : "{}", "", true] }
      rc_comment = FitPerformerPr.run_comment(
        ["--image", "ghcr.io/couchbase/cxx-fit-performer:CXXCBC-7", "--pr-number", "3",
         "--commit-sha", "abcdef1", "--repository", "couchbase/couchbase-cxx-client", "--fit-workflow", "fit-test.yml"],
        env: { "GITHUB_SERVER_URL" => "" }, runner: mock, out: @io
      )
      assert("CLI comment empty GITHUB_SERVER_URL", rc_comment.zero? && calls.size == 2)
      assert_error("missing binary raises Error") { DEFAULT_RUNNER.call(["definitely-nonexistent-binary-fit-pr-test"]) }
    end
  end

  def main(argv)
    return SelfTest.new.run if argv == ["--self-test"]

    case argv.shift
    when "prepare" then run_prepare(argv)
    when "resolve-tag" then run_resolve_tag(argv)
    when "tag" then run_tag(argv)
    when "comment" then run_comment(argv)
    else
      raise Error, "usage: bin/fit-performer-pr.rb {prepare | resolve-tag | tag | comment | --self-test}"
    end
  rescue OptionParser::ParseError, Error => e
    warn e.message
    1
  end
end

exit FitPerformerPr.main(ARGV) if $PROGRAM_NAME == __FILE__
