# Publishing: push the rewritten history to a new repo

This document tells you how to publish the project. The history rewrite is done.
The rewritten `main` branch is ready on your machine. Nothing has been pushed yet.
You do the push now, to a NEW repository.

## Before you start

- The old repository `caraboides/Nodaric` stays private. It is the archive. See the last sections.
- The rewrite files (mailmap and replace-text) live OUTSIDE the repo, for example in
  `~/.config/nodaric-rewrite/`. They are never committed. Do not commit them.
- In the commands below, `<work-email>` is a placeholder. It stands for your old work
  email address. The real string is in the rewrite files outside the repo. Replace
  `<work-email>` with the real string when you run the verify commands.

## 1. Create the new repo

1. Create an empty repository on your hosting site (for example GitHub).
2. Do NOT add a README, a .gitignore, or a license when you create it. Leave it empty.
3. Why: an empty repo accepts the push as a clean fast-forward. If the host creates an
   initial commit for you, the push will conflict with that commit.

## 2. Add the remote and push

Run these commands in your local repo, after the rewrite:

```sh
git remote add new <url>
git push new main
```

- `new` is any remote name you like. `<url>` is the URL of your new repo.
- Push only `main`. There are no tags.

## 3. Verify after the push

Run these checks in the repo after the push. Each check must show NO output.
Replace `<work-email>` with your real old work email string first.

### 3.1 No work email in commit metadata

```sh
git log --all --format='%ae%n%ce' | grep -F '<work-email>'
```

Expected: no output. Every author and committer email must be gone.

### 3.2 No work email in any file content

```sh
git log --all -S'<work-email>' --oneline
```

Expected: no output. Also check every revision directly:

```sh
git rev-list --all | while read rev; do git grep -F '<work-email>' "$rev" --; done
```

Expected: no output. Note: cleaned files contain the text `<work-email>` in place of
the old email. That is expected. The old email string must have zero hits.

### 3.3 No PDFs in any tree

```sh
git log --all -- docs/papers
```

Expected: no commits listed. The `docs/papers` folder is gone from all history.

```sh
git log --all --name-only --pretty=format: | sort -u | grep -i '\.pdf$'
```

Expected: no output. No `.pdf` file exists in any revision.

### 3.4 License is present and untouched

```sh
git show main:LICENSE
```

Expected: the MIT license text appears. Do not change it.

### 3.5 German is gone from the history

The rewrite translated every German commit message. This check is a spot check:

```sh
git log --all --format='%B' | grep -E '[äöüÄÖÜß]'
```

Expected: no output. No German umlauts or ß in any commit message.

## 4. The old repo stays private

- `caraboides/Nodaric` stays PRIVATE. It is the archive of the old work.
- It keeps the pull requests #1 to #5.
- It keeps the old history, including the work email. Do not make it public.
- The NEW repo is the public one. Point people to the new repo.

## 5. How the rewrite was done (background)

The rewrite ran locally with `git-filter-repo` on `main`:

- Mailmap: the work email mapped to `caraboides@googlemail.com` (author and committer).
- Replace-text: the work email string mapped to `<work-email>` in every blob of every
  revision.
- Path purge: `docs/papers/` removed from all trees.
- Commit messages: every German message translated to simple English.
- The mailmap and replace-text files live outside the repo. They are never committed.
- No push happened during the plan. The rewritten `main` stayed local. You push it now,
  with the steps in this document.
