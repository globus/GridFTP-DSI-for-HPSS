# Versioning and Branches

## Purpose
Test builds go out to sites before a release is final. Every build that leaves
this machine must have a version string that means one thing forever. Without
a plan, a small urgent release can take the number that a larger feature was
already using for its test builds, and the same version then refers to two
different builds.

The plan in one sentence: only the branch that ships next gets a release
number; feature branches label their builds with the feature name until they
join a release branch.

## Version strings
The version is set in `AC_INIT` in `configure.ac` and appears in the RPM name,
the tarball name and `HPSS_DSI_ORIGIN`.

| Form | Example | Used for |
|---|---|---|
| `<major>.<minor>` | `2.27` | A final release. |
| `<major>.<minor>~aN` | `2.27~a1` | Development builds of a release branch. |
| `<major>.<minor>~rcN` | `2.27~rc1` | Release candidates. |
| `<base>+<feature>.N` | `2.27~a1+stage.3` | Test builds of a feature branch. `<base>` is the version of the branch it sits on. `<feature>` is the feature label; see [Feature labels](#feature-labels). |

RPM sorts these the way you would expect:
`2.27~a1` < `2.27~a1+stage.3` < `2.27~a2` < `2.27~rc1` < `2.27` < `2.27+stage.4`.

`N` in `+<feature>.N` counts every test build of that feature and never goes
back to 1, even when `<base>` changes. A new feature starts over at 1 under its
own name.

## Feature labels
The label names the feature in `<base>+<feature>.N`, e.g. `stage` or `Task3`.

- Use only letters (upper or lower case) and digits.
- Pick the label when the feature branch starts and never change it.

Why only letters and digits: RPM does not allow `-` in a version, so a label
like `Task-3` fails the RPM build. The characters `.`, `_`, `+`, `~` and `^`
change how RPM splits and sorts the version.

Why the label must not change: RPM compares versions piece by piece. Runs of
letters are compared in ASCII order, where every uppercase letter sorts before
every lowercase one. Runs of digits are compared as numbers, and a number sorts
newer than letters. With one label on a branch, only `<base>` and `N` decide the
order. When the label changes, the order is close to random. For example,
`2.27~a1+Task3.1` sorts older than `2.27~a1+stage.5`, because `T` comes before
`s`.

If a label ever has to change, install the first build under the new label with
`dnf install <file>` or `rpm -Uvh --oldpackage <file>`. `dnf upgrade` may treat
it as a downgrade.

## Branches
- `master`: The latest final release. Only fast-forwarded when a release ships.
- `Release-<major>.<minor>`: The next release, e.g. `Release-2.27`. Based on
  `master`. Urgent fixes and small features go here and ship without waiting
  for anything else. This is the only kind of branch that builds `~aN`, `~rcN`
  or a final version.
- Feature branches: Larger work, e.g. `LBNL-SUB-7777000-Task-3`. Based on the
  current `Release-<major>.<minor>` branch. Builds `<base>+<feature>.N` until
  the feature is merged into a release branch. A feature that a site must sign
  off on stays on its branch until then, even while the release branch builds
  release candidates; see
  [Give a feature to an outside reviewer](#give-a-feature-to-an-outside-reviewer).

## Tags
Tag every build that leaves this machine (a site test, a release candidate or a
final release) before doing anything else to the branch. The tag is the
permanent record of what was built; it keeps the commit even after the branch
is rebased.

Git does not allow `~` in tag names, so tags use this form:

| Version | Tag |
|---|---|
| `2.27` | `Version_2_27` |
| `2.27~rc1` | `Version_2_27RC1` |
| `2.27~a1` | `Version_2_27A1` |
| `2.27~a1+stage.3` | `Version_2_27A1_stage_3` |
| `2.27~a1+Task3.1` | `Version_2_27A1_Task3_1` |

## What to avoid
- Never build two different trees with the same version string. If a build
  went out, the next build gets a new version, even if it only fixes a typo.
- Never give a feature branch a release number (`~aN`, `~rcN`, final) before it
  is merged into a release branch.
- Never rebase a branch that has an untagged build that went out. Tag first.
- Never carry old version commits through a rebase. After a rebase, a feature
  branch has exactly one version commit, at the tip.
- Never use anything but letters and digits in a feature label.
- Never change a feature label on a branch.
- Never merge a feature into a release branch while it waits on outside review.

## Steps

### Start the next release
1. `git switch -c Release-2.27 master`
2. Set `AC_INIT` to `2.27~a1`. The ChangeLog gets an entry once there is
   something to list.
3. Commit as `Version 2.27~a1`.
4. Rebase every feature branch onto `Release-2.27` (see below).

### Make a test build of a feature branch
1. Commit the feature work.
2. Set `AC_INIT` to `<base>+<feature>.N`, where `<base>` is the version of the
   release branch underneath and `N` is one more than the last test build.
3. Add a ChangeLog entry for it, describing what changed since the last test
   build.
4. Commit as `Version <base>+<feature>.N` at the tip of the branch.
5. Build, then tag the commit before handing the build to anyone.

Between rebases the branch may collect several version commits, one per test
build. That is fine: each one is exactly what was built.

### Give a feature to an outside reviewer
Use this when a site must sign off on a feature before it can join a release,
and the feature may end up in a later release. The feature stays off the
release branch, so release work never sits on top of it and the feature can
move to another release without untangling history.

1. Bump the release branch to its next `~rcN` and commit. The ChangeLog entry
   lists only what is on the release branch.
2. Rebase the feature branch onto it, dropping its version commits.
3. Make a test build of the feature (see
   [Make a test build of a feature branch](#make-a-test-build-of-a-feature-branch)).
   Its version is `<base>+<feature>.N` on the rc, e.g. `2.27~rc1+task3.5`. Its
   ChangeLog entry describes the whole feature as someone upgrading from the
   last final release would see it. Tag it, then hand it to the reviewer as a
   release candidate of the feature.
4. Release work continues on the release branch. When the release branch
   moves, rebase the feature onto it. If the reviewer needs the change, make
   the next test build, e.g. `2.27~rc2+task3.6`.
5. When the reviewer signs off, follow
   [Move a feature into a release](#move-a-feature-into-a-release). The next
   release candidate includes the feature.
6. If the release has to ship first, ship it without the feature. Then rebase
   the feature onto the next release branch and continue there, e.g.
   `2.28~a1+task3.7`.

A reviewer's build sorts older than the final release:
`2.27~rc1+task3.5` < `2.27`. If the release ships without the feature,
upgrading to it removes the feature. Tell the reviewer to keep their build
until the release that includes the feature.

### Rebase a feature branch onto a new base
1. Make sure every build that went out from the branch is tagged.
2. Rebase onto the release branch.
3. Drop the old `Version ...` commits and keep their ChangeLog entries as text.
4. Leave one version commit at the tip. It only needs a new version when the
   next test build is made.

### Ship an urgent release before a larger feature
1. Commit the fix or small feature on `Release-<major>.<minor>`.
2. Bump to the next `~rcN`, build, tag, test.
3. When it is ready, set the final version, update the ChangeLog, commit, tag
   and build the release.
4. Fast-forward `master` to the release branch.
5. Start the next release branch from `master` (e.g. `Release-2.28`).
6. Rebase the feature branches onto it. Their next test build uses the new
   base, e.g. `2.28~a1+stage.5`.

### Move a feature into a release
1. Rebase the feature branch onto the release branch, dropping its version
   commits.
2. Fast-forward the release branch to the feature branch.
3. Bump the release branch to the next `~rcN`. The ChangeLog entry lists the
   feature. The feature stops building `+<feature>.N` from here on.
4. Continue with release candidates as usual.

### Ship a final release
1. On the release branch, set `AC_INIT` to `<major>.<minor>` and squash the
   `~aN` and `~rcN` ChangeLog entries into one `Version <major>.<minor>:` entry.
2. Commit, tag, build and upload.
3. Fast-forward `master` to the release branch and push.
4. Start the next release branch (see
   [Start the next release](#start-the-next-release)).
