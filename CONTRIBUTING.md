# Contributing to Vitess

## Workflow

For all contributors, we recommend the standard [GitHub flow](https://guides.github.com/introduction/flow/)
based on [forking and pull requests](https://guides.github.com/activities/forking/).

For significant changes, please [create an issue](https://github.com/vitessio/vitess/issues)
to let everyone know what you're planning to work on, and to track progress and design decisions.

## Guidance for Novice Vitess Developers

**Please read [vitess.io/contributing/](https://vitess.io/contributing/)** where we provide more information:

* How to make yourself familiar with Go and Vitess.
* How to go through the GitHub workflow.
* What to look for during code reviews.

### Contributions Related to Spelling and Grammar

At this time, we will not be accepting contributions that only fix spelling, naming or grammatical errors in documentation, code, comments or elsewhere, from accounts created in the last 365 days. We appreciate your interest in contributing to Vitess, and we encourage you to contribute in other ways.

## Who can open pull requests

We welcome contributions from people who use Vitess and care about making it better, and we would like pull requests to be open
to everyone. Recently, that has not worked out. We have received too many pull requests that clearly bring nothing of
value, and reviewing them takes time away from the contributions that do, and from our own work on Vitess.

So we now only accept pull requests from people that a maintainer has vouched for. They are listed in
[.github/VOUCHED.td](.github/VOUCHED.td). Pull requests from anyone else are closed automatically. Anyone can open issues.

**We are not interested in issue sniping:** picking an issue from our tracker and opening a pull request for it, when that is
all you bring to it. Finding a problem, understanding it and deciding what to do about it is most of the work, and for
an issue that we track, much of that is already done. Such a pull request costs us review time and adds nothing of value, even if
the change is correct. We will close it, and it will not get you added to the list.

What we do value:

* Reports of problems that you ran into yourself, with a way to reproduce them, and fixes for those problems.
* Improvements that you need for your own use of Vitess, discussed in an issue first.
* New information on an existing issue, such as a reproduction, an analysis of the cause, or how it affects your deployment.

To be added to the list, open an issue, or comment on an existing one that affects you. Describe the problem and how you use
Vitess, and say that you would like to work on it.

Maintainers vouch for someone by adding their GitHub username to the list. To accept a single pull request without vouching for
its author, a maintainer can reopen it after it was closed, and it will stay open.

## Pull requests and maintainer review

Maintainer review time is the scarce resource in this project. A pull request should represent real work and understanding on
the author's side, not only a change that compiles.

**You are welcome to use AI tools to do valuable work**, whether that is investigating a problem, writing code and tests, or
putting your thoughts into clear English. We use them too. What matters to us is what you bring: a problem worth solving,
an understanding of the change, and the judgement that it is right.

An open issue is not an invitation to submit a fix. If you want to work on one, it should be because the problem affects you
or you are invested in the project. We close pull requests that are only [issue sniping](#who-can-open-pull-requests)
without reviewing them.

**Talk to us yourself.** We are not interested in playing a game of telephone with your agent or bot. When a maintainer asks a
question or leaves a review comment, we want your answer: from someone who understands the change and can explain and
defend it. Using AI to find or phrase that answer is fine, passing our questions to an agent and its replies back to us is not. We may
close pull requests where that happens.

When you open a pull request, please fill out the "Motivation" section of the pull request template: how you use Vitess,
and whether you ran the change against a real Vitess deployment (in any environment, not only production).
For a bug fix, show how you reproduced the problem, ideally with a test that fails without your change.

Pull requests from authors who do not use Vitess, or who did not run their change, are not rejected on principle, but they
are reviewed last and need stronger evidence that the change is correct and wanted. Maintainers may close pull requests that
leave the Motivation section empty or generic without reviewing them. Documentation, CI and test-only changes do not need
to have been run against a deployment.

Please also keep to one open pull request at a time until your first one has been merged.
