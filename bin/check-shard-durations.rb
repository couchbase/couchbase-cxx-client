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

# Warns when the test step of a sharded matrix job took longer than the
# threshold, so the shard count is raised before the step budget is reached.
#
# A sharded job is a matrix `include:` entry carrying shard_index and
# shard_total. GitHub names its job "<job id> (<entry values, in order>)", which
# is how a run's job is matched back to the entry; the warning is annotated on
# that entry's line of the workflow file. The timed step is the one whose env
# sets CB_TEST_SHARD_INDEX, matched by its name with ${{ }} expressions taken
# as wildcards. Queueing, setup and teardown steps are not counted.
#
# Warnings do not fail the check. An unreadable workflow, an API error, a
# sharded job with no CB_TEST_SHARD_INDEX step, or a sharded entry with no job
# of that name in the run does: the last means the names no longer match, and
# that shard would otherwise pass unchecked. A job that never reached its test
# step has no duration and is skipped.
#
#   bin/check-shard-durations.rb                     # in CI: GITHUB_REPOSITORY, GITHUB_RUN_ID
#   bin/check-shard-durations.rb --run 48346427916   # a past run of couchbase/couchbase-cxx-client
#   bin/check-shard-durations.rb --self-test         # run built-in fixture checks

require "json"
require "open3"
require "optparse"
require "psych"
require "time"

module CheckShardDurations
  class Error < StandardError; end

  Shard = Struct.new(:job_name, :line, :index, :total, :step_pattern, :step_budget)
  Finding = Struct.new(:path, :line, :title, :message)

  module_function

  # Maps each sharded job's display name to its include entry (1-based line).
  def shards(workflow_text)
    root = Psych.parse(workflow_text)&.root or raise Error, "workflow is empty"
    jobs = lookup(root, "jobs") or raise Error, "workflow has no jobs"
    pairs(jobs).each_with_object({}) do |(id, job), result|
      include = dig(job, "strategy", "matrix", "include")
      next unless include.is_a?(Psych::Nodes::Sequence)

      step = test_step(job)
      include.children.each do |entry|
        values = entry.to_ruby
        next unless values.is_a?(Hash) && values.key?("shard_index") && values.key?("shard_total")

        name = "#{id.value} (#{values.values.join(', ')})"
        step or raise Error, "job #{id.value} is sharded but no step sets CB_TEST_SHARD_INDEX"
        result[name] = Shard.new(name, entry.start_line + 1, values["shard_index"], values["shard_total"],
                                 step_pattern(step["name"]), step["timeout-minutes"])
      end
    end
  end

  # The step of a job node that receives the shard index, as a plain hash.
  def test_step(job)
    steps = lookup(job, "steps")&.to_ruby || []
    steps.find { |step| step.is_a?(Hash) && step.dig("env", "CB_TEST_SHARD_INDEX") }
  end

  # The rendered step name: "Run unit tests (${{ matrix.sanitizer }})" matches "Run unit tests (valgrind)".
  def step_pattern(template)
    raise Error, "the CB_TEST_SHARD_INDEX step needs a name" unless template

    parts = template.split(/\$\{\{.*?\}\}/, -1).map { |part| Regexp.escape(part) }
    Regexp.new("\\A#{parts.join('.*')}\\z")
  end

  def findings(path, workflow_text, jobs, threshold_minutes)
    by_name = shards(workflow_text)
    missing = by_name.keys - jobs.map { |j| j["name"] }
    raise Error, "sharded jobs of #{path} missing from the run: #{missing.join('; ')}" unless missing.empty?

    jobs.filter_map do |job|
      shard = by_name[job["name"]] or next
      step = (job["steps"] || []).find { |s| s["name"].match?(shard.step_pattern) }
      next unless step && step["started_at"] && step["completed_at"]

      seconds = Time.parse(step["completed_at"]) - Time.parse(step["started_at"])
      next unless seconds > threshold_minutes * 60

      budget = shard.step_budget ? " of its #{shard.step_budget}-minute budget" : ""
      Finding.new(path, shard.line, "Shard over #{threshold_minutes} min",
                  "#{shard.job_name}: step \"#{step['name']}\" took #{(seconds / 60).ceil} min#{budget} " \
                  "(#{step['conclusion'] || step['status']}), over the #{threshold_minutes}-minute target. " \
                  "Consider raising shard_total from #{shard.total} to #{shard.total + 1} for every entry of this group.")
    end
  end

  def run_jobs(repo, run_id, attempt)
    path = "repos/#{repo}/actions/runs/#{run_id}"
    path += "/attempts/#{attempt}" if attempt
    out, err, status = Open3.capture3("gh", "api", "--paginate", "--jq", ".jobs[]", "#{path}/jobs")
    raise Error, "gh api #{path}/jobs failed: #{err.strip}" unless status.success?

    out.each_line.map { |line| JSON.parse(line) }
  end

  def report(finding)
    if ENV["GITHUB_ACTIONS"]
      puts "::warning file=#{finding.path},line=#{finding.line},title=#{finding.title}::#{finding.message}"
    else
      puts "#{finding.path}:#{finding.line}: warning: #{finding.message}"
    end
  end

  def lookup(mapping, key)
    pairs(mapping).find { |k, _| k.value == key }&.last
  end

  def dig(node, *keys)
    keys.reduce(node) { |n, key| n.is_a?(Psych::Nodes::Mapping) ? lookup(n, key) : nil }
  end

  def pairs(mapping)
    mapping.children.each_slice(2)
  end

  def self_test
    workflow = <<~YAML
      jobs:
        unit:
          strategy:
            matrix:
              sanitizer: [asan]
              include:
                - { sanitizer: valgrind, shard_index: 1, shard_total: 2 }
                - { sanitizer: valgrind, shard_index: 2, shard_total: 2 }
          steps:
            - name: Install dependencies
            - name: Run unit tests (${{ matrix.sanitizer }})
              timeout-minutes: 90
              env:
                CB_TEST_SHARD_INDEX: ${{ matrix.shard_index }}
        integration:
          strategy:
            matrix:
              include:
                - sanitizer: valgrind
                  tls: plain
                  shard_index: 1
                  shard_total: 1
          steps:
            - name: Run integration tests (${{ matrix.sanitizer }}, ${{ matrix.tls }})
              env:
                CB_TEST_SHARD_INDEX: ${{ matrix.shard_index }}
    YAML
    t0 = Time.utc(2026, 12, 1, 10)
    at = ->(minutes) { (t0 + (minutes * 60)).iso8601 }
    # Every job runs 120 min with 30 min of setup, so only the test step's time can decide a finding.
    job = lambda do |name, step_name, minutes|
      { "name" => name, "conclusion" => "success", "started_at" => at.call(0), "completed_at" => at.call(120),
        "steps" => [{ "name" => "Install dependencies", "started_at" => at.call(0), "completed_at" => at.call(30) },
                    { "name" => step_name, "conclusion" => "success",
                      "started_at" => at.call(30), "completed_at" => at.call(30 + minutes) }] }
    end
    jobs = [
      job.call("unit (asan)", "Run unit tests (asan)", 90),                                         # not sharded
      job.call("unit (valgrind, 1, 2)", "Run unit tests (valgrind)", 60),                           # at the threshold
      job.call("unit (valgrind, 2, 2)", "Run unit tests (valgrind)", 60.5),                         # over by seconds
      job.call("integration (valgrind, plain, 1, 1)", "Run integration tests (valgrind, plain)", 75), # block-style entry
      { "name" => "unit (valgrind, 1, 2)", "conclusion" => "failure",                               # test step not reached
        "steps" => [{ "name" => "Install dependencies", "started_at" => at.call(0), "completed_at" => at.call(70) }] }
    ]
    got = findings("w.yml", workflow, jobs, 60).map { |f| [f.line, f.message[/\A.*? took \d+ min[^(]*/], f.message[/from \d+ to \d+/]] }
    want = [[8, %(unit (valgrind, 2, 2): step "Run unit tests (valgrind)" took 61 min of its 90-minute budget ), "from 2 to 3"],
            [19, %(integration (valgrind, plain, 1, 1): step "Run integration tests (valgrind, plain)" took 75 min ), "from 1 to 2"]]
    raise Error, "self-test: got #{got.inspect}, want #{want.inspect}" unless got == want

    expect_error = lambda do |suffix, &block|
      block.call
      raise Error, "self-test: no error ending #{suffix.inspect}"
    rescue Error => e
      raise unless e.message.end_with?(suffix)
    end
    expect_error.call("integration (valgrind, plain, 1, 1)") { findings("w.yml", workflow, jobs.first(3), 60) }
    expect_error.call("no step sets CB_TEST_SHARD_INDEX") { shards(workflow.sub(/^ *CB_TEST_SHARD_INDEX:.*\n/, "")) }

    puts "self-test passed"
    0
  end

  def main(argv)
    return self_test if argv == ["--self-test"]

    options = {
      workflow: ".github/workflows/sanitizers.yml",
      threshold: 60,
      repo: ENV.fetch("GITHUB_REPOSITORY", "couchbase/couchbase-cxx-client"),
      run: ENV.fetch("GITHUB_RUN_ID", nil),
      attempt: ENV.fetch("GITHUB_RUN_ATTEMPT", nil)
    }
    OptionParser.new do |o|
      o.on("--workflow PATH") { |v| options[:workflow] = v }
      o.on("--threshold-minutes N", Integer) { |v| options[:threshold] = v }
      o.on("--repo OWNER/NAME") { |v| options[:repo] = v }
      o.on("--run ID") { |v| options[:run] = v; options[:attempt] = nil }
    end.parse!(argv)
    raise Error, "no run: pass --run or set GITHUB_RUN_ID" unless options[:run]

    jobs = run_jobs(options[:repo], options[:run], options[:attempt])
    found = findings(options[:workflow], File.read(options[:workflow]), jobs, options[:threshold])
    found.each { |f| report(f) }
    puts "no sharded job over #{options[:threshold]} min" if found.empty?
    0
  rescue Error, Errno::ENOENT, Psych::SyntaxError => e
    warn "check-shard-durations: #{e.message}"
    1
  end
end

exit CheckShardDurations.main(ARGV) if $PROGRAM_NAME == __FILE__
