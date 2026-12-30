# Apache SkyWalking BanyanDB release guide

This documentation guides the release manager to release the SkyWalking BanyanDB in the Apache Way, and also helps people to check the release for vote.

## Prerequisites

1. Close(if finished, or move to next milestone otherwise) all issues in the current milestone from [skywalking-banyandb](https://github.com/apache/skywalking-banyandb/milestones) and [skywalking](https://github.com/apache/skywalking/milestones), create a new milestone if needed.
2. Generate, review and commit the notes of the version in [CHANGES.md](../CHANGES.md), as described in [Write the release notes](#write-the-release-notes). They must be merged before you create the tag.

## Write the release notes

Contributors do not edit `CHANGES.md`. They write a "Release note" section in the pull request description, and `scripts/release_notes.py` collects these sections. It needs Python 3 and the [GitHub CLI](https://cli.github.com/), logged in with `gh auth login`.

1. Create a branch from the one you release from. For a patch release, that is the release branch, such as `0.12.x`.

    ```shell
    export VERSION=<the version to release>
    export PREVIOUS=<the last released version, patch releases included>
    export BASE=<main, or the release branch>
    git fetch origin --tags
    git checkout -b "release-notes-$VERSION" "origin/$BASE"
    ```

1. Print the notes without changing the file.

    ```shell
    scripts/release_notes.py --version "$VERSION" --since "v$PREVIOUS" --dry-run
    ```

    The script takes the pull requests from the commits since the previous tag, and lists what needs your attention:

    * Pull requests without a "Release note" section, for which it uses the title. Edit their descriptions on GitHub, with a note or `NONE`, and run the script again.
    * Pull requests that edited `CHANGES.md` or are already listed there. It skips them, so check that their entries are present.
    * Pull requests that the previous release already contains as cherry-picks. It skips them.
    * Commits that were cherry-picked, and commits without a pull request. Add an entry by hand for the latter if users notice the change.

1. Run the same command without `--dry-run` to add the notes to `CHANGES.md`. It keeps the existing entries, and running it again adds only pull requests that are not listed yet.

1. Review the wording and the headings, commit the file, and get it merged with a pull request.

1. After a patch release, copy its section to `CHANGES.md` on `main`.

## Add your GPG public key to Apache svn

1. Log in [id.apache.org](https://id.apache.org/) and submit your key fingerprint.

1. Add your GPG public key into [SkyWalking GPG KEYS](https://dist.apache.org/repos/dist/release/skywalking/KEYS) file, **you can do this only if you are a PMC member**.  You can ask a PMC member for help. **DO NOT override the existed `KEYS` file content, only append your key at the end of the file.**

## Build and sign the source code package

```shell
export VERSION=<the version to release>
git clone git@github.com:apache/skywalking-banyandb && cd skywalking-banyandb
git tag -a "v$VERSION" -m "Release Apache SkyWalking BanyanDB $VERSION"
git push --tags
make clean && make release-assembly
```

`make release-assembly` writes six archives under `build/`, each with `.asc` and `.sha512` (18 files):

* `skywalking-banyandb-${VERSION}-src.tgz`
* `skywalking-banyandb-${VERSION}-banyand.tgz`
* `skywalking-banyandb-${VERSION}-bydbctl.tgz`
* `skywalking-banyandb-${VERSION}-fodc-agent.tgz`
* `skywalking-banyandb-${VERSION}-fodc-proxy.tgz`
* `skywalking-banyandb-${VERSION}-canopy.tgz`

Go binary packages include the SkyWalking Eyes output from `dist/` (`LICENSE`, `NOTICE`, `licenses/`). `make license-dep` writes the Go Eyes inventory into `dist/LICENSE`. Because MCP has no independent archive, each Go binary package that stages `mcp/dist` also ships `mcp/LICENSE`, `mcp/licenses/`, and `mcp/package-lock.json` (still without `node_modules`). The Canopy archive ships `canopy/LICENSE` and `canopy/licenses/` instead.

## Upload to Apache svn

```shell
make release-push-candidate
```

The script will upload the source code package and binary package to the Apache SVN staging repository. The script will ask for your Apache ID and password. **You can do this only if you are a PMC member**.

After the script is finished, you will get the vote mail subject and content based on the following template.

Call for vote in `dev@skywalking.apache.org`

```text
Subject: [VOTE] Release Apache SkyWalking BanyanDB version $VERSION

Content:

Hi the SkyWalking Community:
This is a call for vote to release Apache SkyWalking BanyanDB version $VERSION.

Release notes:

 * https://github.com/apache/skywalking-banyandb/blob/v$VERSION/CHANGES.md

Release Candidate:

 * https://dist.apache.org/repos/dist/dev/skywalking/banyandb/$VERSION
 * sha512 checksums
   - sha512xxxxyyyzzz skywalking-banyandb-$VERSION-src.tgz
   - sha512xxxxyyyzzz skywalking-banyandb-$VERSION-banyand.tgz
   - sha512xxxxyyyzzz skywalking-banyandb-$VERSION-bydbctl.tgz
   - sha512xxxxyyyzzz skywalking-banyandb-$VERSION-fodc-agent.tgz
   - sha512xxxxyyyzzz skywalking-banyandb-$VERSION-fodc-proxy.tgz
   - sha512xxxxyyyzzz skywalking-banyandb-$VERSION-canopy.tgz

Release Tag :

 * (Git Tag) v$VERSION

Release Commit Hash :

 * https://github.com/apache/skywalking-banyandb/tree/<Git Commit Hash>

Keys to verify the Release Candidate :

 * https://dist.apache.org/repos/dist/release/skywalking/KEYS

Guide to build the release from source :

 * https://github.com/apache/skywalking-banyandb/blob/v$VERSION/docs/installation/binaries.md#build-from-source

Voting will start now and will remain open for at least 72 hours, all PMC members are required to give their votes.

[ ] +1 Release this package.
[ ] +0 No opinion.
[ ] -1 Do not release this package because....

Thanks.

[1] https://github.com/apache/skywalking/blob/master/docs/en/guides/How-to-release.md#vote-check
```

## Vote Check

All PMC members and committers should check these before voting +1:

1. Features test.
1. All artifacts in the staging repository are published with `.asc` and `.sha512` files.
1. Source and distribution packages (`skywalking-banyandb-$VERSION-{src,banyand,bydbctl,fodc-agent,fodc-proxy,canopy}.tgz`, 18 files)
are in `https://dist.apache.org/repos/dist/dev/skywalking/banyandb/$VERSION` with `.asc` and `.sha512`.
1. `LICENSE` and `NOTICE` are in source codes and distribution packages.
1. Check `sha512sum -c skywalking-banyandb-*$VERSION*.tgz.sha512`.
1. Check GPG signature. Download KEYS and import them by `curl https://www.apache.org/dist/skywalking/KEYS -o KEYS && gpg --import KEYS`. Check `gpg --batch --verify skywalking-banyandb-*$VERSION*.tgz.asc skywalking-banyandb-*$VERSION*.tgz`.
1. Build distribution from source code package by following this [the build guide](#build-and-sign-the-source-code-package).
1. Licenses header check.

Vote result should follow these:

1. PMC vote is +1 binding, all others is +1 no binding.

1. Within 72 hours, you get at least 3 (+1 binding), and have more +1 than -1. Vote pass. 

1. **Send the closing vote mail to announce the result**.  When count the binding and no binding votes, please list the names of voters. An example like this:

   ```
   [RESULT][VOTE] Release Apache SkyWalking BanyanDB version $VERSION
   
   3 days passed, we’ve got ($NUMBER) +1 bindings:
   xxx
   xxx
   xxx
   ...
   (list names)
    
   I’ll continue the release process.
   ```

## Publish release

1. Move source codes tar balls and distributions to `https://dist.apache.org/repos/dist/release/skywalking/`, **you can do this only if you are a PMC member**.

    ```shell
    export SVN_EDITOR=vim
    svn mv https://dist.apache.org/repos/dist/dev/skywalking/banyandb/$VERSION https://dist.apache.org/repos/dist/release/skywalking/banyandb
    # ....
    # enter your apache password
    # ....
    ```
 
1. Remove last released tar balls from `https://dist.apache.org/repos/dist/release/skywalking`

1. Refer to the previous [PR](https://github.com/apache/skywalking-website/pull/118), update news and links on the website. There are seven files need to modify.

1. Update [Github release page](https://github.com/apache/skywalking-banyandb/releases), follow the previous convention.

1. Send ANNOUNCE email to `dev@skywalking.apache.org` and `announce@apache.org`, the sender should use his/her Apache email account. You can get the permlink of vote thread at [here](https://lists.apache.org/list.html?dev@skywalking.apache.org).

    ```
    Subject: [ANNOUNCEMENT] Apache SkyWalking BanyanDB $VERSION Released

    Content:

    Hi the SkyWalking Community

    On behalf of the SkyWalking Team, I’m glad to announce that SkyWalking BanyanDB $VERSION is now released.

    SkyWalking BanyanDB: An observability database, aims to ingest, analyze and store Metrics, Tracing and Logging data.

    SkyWalking: APM (application performance monitor) tool for distributed systems, especially designed for microservices, cloud native and container-based (Docker, Kubernetes, Mesos) architectures.

    Vote Thread: $VOTE_THREAD_PERMALINK

    Download Links: https://skywalking.apache.org/downloads/

    Release Notes : https://github.com/apache/skywalking-banyandb/blob/v$VERSION/CHANGES.md

    Website: https://skywalking.apache.org/

    SkyWalking BanyanDB Resources:
    - Issue: https://github.com/apache/skywalking/issues
    - Mailing list: dev@skywalkiing.apache.org
    - Documents: https://github.com/apache/skywalking-banyandb/blob/v$VERSION/README.md

    The Apache SkyWalking Team
    ```
    
    