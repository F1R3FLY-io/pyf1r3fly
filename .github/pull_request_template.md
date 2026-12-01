<!--
Security fix: do not describe an undisclosed vulnerability here.
Use neutral text. Report the vulnerability privately through the repository's
Security tab ("Report a vulnerability"), not in an issue or pull request.
-->

## What

## Why

<!-- Link the issue, FIP, discussion, or the node or system-integration pull request this change supports. -->

## Verification

<!-- State the checks that you ran and the checks that you did not run.
     Name the node build (f1r3node-rust commit or image digest) for integration tests. -->

## Checklist

- [ ] New behavior has tests.
- [ ] Public API, CLI, and configuration changes have documentation.
- [ ] Code, commits, fixtures, and logs contain no secrets, credentials, or PII.
- [ ] Changes to `protobuf/` and `f1r3fly/pb/` come from `update-protobufs` and `update-generated`, and `protobuf/SOURCE` names the node commit, or this pull request does not change them.
- [ ] Changes to block hashes or commitments match the node: tests use blocks that a node produced, or this pull request does not change them.
- [ ] This pull request does not describe an undisclosed vulnerability.
