# Security Policy

## Reporting a Vulnerability

Report a vulnerability **privately**. Do not put it in a pull request, a
commit, or a discussion.

Use GitHub's private vulnerability reporting. Open the **Security** tab of
this repository and click **Report a vulnerability**. GitHub then makes a
private advisory that only the maintainers can see.

Include this data if you can:

- A description of the vulnerability and its effect
- The steps to reproduce it, if possible with a proof of concept
- The affected module, branch and commit
- A possible fix

## What to Expect

- We try to acknowledge your report in **3 business days**.
- We use **coordinated disclosure**. Give us time to release a fix before you
  disclose the vulnerability. If you agree, we name you in the advisory.

## Scope

In scope: the `f1r3fly` package in this repository. This includes key
handling, signatures, block hashes, deploy construction and the gRPC client.

Out of scope:

- Vulnerabilities in the node. Report them to
  [f1r3node-rust](https://github.com/F1R3FLY-io/f1r3node-rust/security).
- Vulnerabilities in third-party dependencies. Report them to the dependency.
  Dependabot monitors the dependencies of this repository.
- Problems that need physical access to a host, or a host that an attacker
  already controls.

## Supported Versions

pyf1r3fly has no released version. Users pin a commit of `main`. A fix goes
into `main` with the next promotion, or with a `hotfix/*` pull request when it
is urgent. Report against the latest `dev` or `main` commit, and name the
commit that you found the problem in.

## Fixes

Do not describe an undisclosed vulnerability in a branch name, a commit
message or a pull request. The pull request template gives this rule. Use
neutral text until the advisory is public.
