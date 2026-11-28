## Branch sweep (work breakdown rank 17)

`hive/cp/branch_sweep.py` classifies every branch of a bare repository that is
not merged into the target branch and, on request, archives and deletes the
ones that carry nothing worth keeping. The tool is a one-time approved job for
the pile of unmerged `review/`, `hv/`, `fix/` and `freebuff/` branches on the
working remote. It talks only to the repository path it is given, never calls
the bus, never pushes anywhere else and never force-pushes.

### Classes

| Class | Rule | Deleted by `apply --apply` |
|---|---|---|
| `redundant` | `git cherry <target> <branch>` lists no `+` commit: every commit is patch-equivalent to one on the target | yes |
| `superseded` | the tip is an ancestor of another unmerged branch's tip (identical tips keep the lexicographically first name) | yes |
| `abandoned` | tip committer date older than `--max-age-days` (default 14) and no open job lists the branch as its `head_branch` | yes |
| `live` | everything else | never |

Protected names are classified for the report but never deleted: the target,
`main`, `master`, and anything under `release/`, `deploy/` or `kb/`.

### Commands

```
python -m hive.cp.branch_sweep report --repo /path/to/repo.git --target main \
    --open-jobs open-jobs.json [--max-age-days 14] [--format json|table|both]

python -m hive.cp.branch_sweep apply --repo /path/to/repo.git --target main \
    --open-jobs open-jobs.json [--max-delete 50] [--date YYYYMMDD] \
    [--manifest sweep-manifest.json] [--apply]
```

`report` is read-only and prints counts per class and per prefix as JSON and as
a table. `apply` is a dry run unless `--apply` is present. A live run, for each
branch it will delete and in this order: creates the tag
`archive/<YYYYMMDD>/<branch>` at the tip (an existing tag at the same tip is
reused, one pointing elsewhere stops that branch), confirms the tag, then
deletes the branch with a compare-and-delete against the classified tip. A
branch that moved since classification, or whose tag could not be written, is
reported under `failed` and kept. At most `--max-delete` branches (default 50)
are deleted per run; the rest are listed as skipped.

The open-jobs file is a JSON list of branch names, a list of objects with a
`head_branch` field, or an object with a `head_branches` list. Export it from
the bus before the run; the tool itself never contacts the bus.

### Manifest and undo

Every run prints (and with `--manifest` writes) a JSON manifest with the
classification, tag and tip of each deleted branch, plus an `undo` command per
entry of the form `git update-ref refs/heads/<branch> <tip>`. Running those
commands against the same repository restores the branches exactly. A second
run after a successful sweep deletes nothing.
