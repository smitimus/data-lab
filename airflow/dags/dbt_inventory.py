#!/usr/bin/env python3
"""
dbt_inventory.py — the dbt project's own answer to "how big is each layer?"
==========================================================================
WHY THIS EXISTS
---------------
`grocery_dbt.py` used to carry two hand-maintained inventories: a
`STAGING_MODELS` list (one Airflow task per model) and a `MART_MODELS` list
that NOTHING read, because `run_marts` selects the whole `marts` path. Both
rotted independently of the project — by 2026-09-04 `MART_MODELS` listed 28 of
42 marts, so the 13 models a reader would conclude did not exist
(mart_attendance_compliance, mart_category_sales_performance, mart_fleet_cost,
mart_inventory_valuation, mart_labor_cost_by_department, mart_loyalty_engagement,
mart_loyalty_rfm, mart_order_cycle_time, mart_product_price_elasticity,
mart_promotion_redemption, mart_route_efficiency, mart_shrinkage_analysis,
mart_supply_chain_kpis) were all real, all built by `--select marts`. A list
that no code reads is a comment that lies (t_5697f5b4).

The numbers in the DAG docstring, the DAG description and four docs files did
the same thing one layer at a time: five files each asserting a different,
frozen count. So this module does not hardcode a count either — it reads the
count from the dbt **manifest**, the artifact dbt's own node graph is built
from, and the DAG formats its documentation from that.

WHERE THE MANIFEST COMES FROM
-----------------------------
`<project>/target/manifest.json` — the dbt convention, and where this
deployment already keeps it. `target/` is gitignored (`airflow/dbt/**/target/`),
so the manifest is a build artifact of the deployed project, not a checked-in
file, and every container that mounts the project (`airflow-scheduler`,
`airflow-dag-processor`, `airflow-worker`, `dbt-docs`) sees the same one at
`/opt/airflow/dbt/grocery/target/manifest.json`. That is the same path
`tools/record_source_freshness.py` reads for its source inventory.

`target-path` is read from `dbt_project.yml` rather than assumed, because a
project that moves it would otherwise silently send this module to a path that
does not exist — and "the manifest is missing" is the one answer that must
never be the default.

It is never WRITTEN here and never fetched. A DAG file must not shell out to
`dbt parse` at parse time: it would run every time the scheduler re-parses
(a database-less parse still costs seconds and needs a profile), and a DAG that
depends on a subprocess to document itself is a DAG that can fail to load
because a subprocess failed. The manifest is refreshed by the dbt commands the
pipeline already runs, and by `dbt-docs` on startup.

MISSING, STALE, INVALID — none of them are silent
-------------------------------------------------
Three states must be visible, because each one used to be a wrong number in
prose:

* **missing** — dbt has not parsed this project yet (a fresh boot before the
  first run). Falls back to the model files on disk, and says so in the label.
* **stale** — a model file is newer than the manifest, i.e. the tree moved and
  the artifact did not. The manifest's counts are NOT published: the inventory
  falls back to the files, which are current, and names the files that are
  newer so the reason is on the page.
* **invalid** — the file exists and does not parse, or parses to something that
  is not a manifest. NOT masked by a fallback: a corrupt artifact is a
  different failure from an absent one, and silently counting the files would
  hide it. Raises, and the DAG says the inventory is unavailable.

WHAT IS DELIBERATELY NOT PUBLISHED: `metadata.generated_at`
-----------------------------------------------------------
Every dbt command rewrites `target/manifest.json`, and each rewrite gets a new
`generated_at`. Publishing that timestamp in the DAG description would make the
serialized DAG a function of the CLOCK rather than of the project — and Airflow
3.3.0 writes a new `dag_version` + `serialized_dag` row whenever the serialized
content changes (see `SerializedDagModel.write_dag`; it skips the write only when
`dag_hash` is unchanged). Measured on dev/106 before this rule existed: 19
`serialized_dag` rows / 19 distinct hashes for `grocery_dbt` in 12 hours, every
one of them differing from its neighbour only in `generated_at`, and `airflow
dags list` growing a row per dbt invocation (t_7d7292c1).

So the published provenance identifies the ARTIFACT by a digest of the inventory
it yielded (stable while the model set is unchanged), not by when it was written.
`generated_at` stays on the object and in `--json` output, where a human asking
"when was the manifest built?" can read it without putting the answer into the
serialized DAG.

`load()` never raises for missing/stale — a DAG whose documentation cannot be
derived must still LOAD, or a cosmetic concern takes the whole pipeline down.
It raises only when there is no defensible inventory at all. Every degradation
is returned as a warning AND rendered into the documentation, so a reader
cannot mistake a fallback for a manifest-backed count.

RUN
---
The DAG imports this (`from dbt_inventory import load`) at parse time; this
module is never a task. Standalone, which is how a human checks what a slot
would publish:

    python /opt/airflow/dags/dbt_inventory.py
    python /opt/airflow/dags/dbt_inventory.py --project /opt/airflow/dbt/grocery --json
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from typing import Iterable

# PyYAML is a hard dependency of Airflow itself (every config parser uses it),
# so importing it here needs no new requirement. It is imported lazily anyway:
# if some environment ever lacks it, the only thing lost is reading
# `target-path` / materialization out of dbt_project.yml, and the caller gets
# the documented defaults with a warning rather than an ImportError at DAG
# parse time.
try:
    import yaml
except ImportError:  # pragma: no cover - Airflow always ships PyYAML
    yaml = None


# The layer directories under models/, in build order. `intermediate` sits
# between staging and marts in the DAG and is counted for the same reason.
LAYERS = ("staging", "intermediate", "marts")

# Layer key -> how the layer is NAMED in prose. The key is the directory name
# (that is what the manifest's `path` field is matched on), but "47 marts
# tables" is not English: the directory is plural, the noun is singular.
LAYER_LABELS = {"staging": "staging", "intermediate": "intermediate",
                "marts": "mart"}

# Directories dbt either writes or owns wholesale. A file under any of them is
# not an input to the manifest, so it must not make the manifest look stale
# (target/ is where dbt writes the manifest itself; dbt_packages/ is installed
# by `dbt deps`, not authored).
SKIP_DIRS = frozenset({
    "target", "logs", "dbt_packages", "__pycache__", ".git", ".pytest_cache",
})

# The dbt_project.yml keys that name a directory of files dbt READS. Staleness
# is judged only over these.
DBT_PATH_KEYS = (
    "model-paths", "analysis-paths", "test-paths", "seed-paths",
    "macro-paths", "snapshot-paths", "docs-paths",
)

# Used only when dbt_project.yml is unreadable. Kept to the same six directories
# so the fallback cannot start flagging unrelated trees.
DEFAULT_INPUT_DIRS = ("models", "analyses", "tests", "seeds", "macros",
                      "snapshots")

# How many stale files are named in the warning. Enough to point at the model
# that was just added; short enough that the DAG description stays readable.
MAX_STALE_NAMES = 5

DEFAULT_PROJECT_DIR = "/opt/airflow/dbt/grocery"


class InventoryError(RuntimeError):
    """No inventory could be derived, and none may be invented."""


class ManifestMissing(InventoryError):
    """No manifest on disk (dbt has not parsed this project yet)."""


class ManifestInvalid(InventoryError):
    """The manifest is present but is not a readable dbt manifest."""


# ------------------------------------------------------------------ paths ----

def project_dir(explicit: str | None = None) -> str:
    """Resolve the dbt project directory.

    Order: explicit argument, then ``DBT_PROJECT_DIR``, then the directory that
    sits next to the deployed ``dags`` mount, then the container default. The
    sibling lookup is what makes this work unchanged in three places: inside
    the containers (``/opt/airflow/dags`` + ``/opt/airflow/dbt``), inside a
    repo checkout (``airflow/dags`` + ``airflow/dbt``), and under a test's
    ``DAGS_DIR`` pointing at a candidate tree.
    """
    if explicit:
        return os.path.abspath(explicit)
    env = os.environ.get("DBT_PROJECT_DIR")
    if env:
        return os.path.abspath(env)
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # dags/
    sibling = os.path.join(os.path.dirname(here), "dbt", "grocery")
    if os.path.isdir(sibling):
        return sibling
    return DEFAULT_PROJECT_DIR


def _project_yaml(project: str) -> dict:
    """dbt_project.yml as a dict, or {} when it is missing or unparseable.

    A malformed project file is dbt's problem to report, not this module's to
    raise over: the inventory can still be read from the manifest or the
    model files, so the defaults stand in.
    """
    cfg = os.path.join(project, "dbt_project.yml")
    if yaml is None or not os.path.exists(cfg):
        return {}
    try:
        with open(cfg) as fh:
            data = yaml.safe_load(fh) or {}
    except Exception:
        return {}
    return data if isinstance(data, dict) else {}


def _project_name(project: str) -> str:
    return str(_project_yaml(project).get("name") or "grocery")


def input_dirs(project: str) -> list[str]:
    """The directories dbt READS in this project, from its own dbt_project.yml.

    Read rather than assumed, because the project's `tools/` directory is not a
    dbt path — nothing under it can affect the manifest, and walking the whole
    tree would declare the manifest stale the moment anyone edited a helper
    script. Only the declared input dirs are consulted.
    """
    cfg = _project_yaml(project)
    found: list[str] = []
    for key in DBT_PATH_KEYS:
        value = cfg.get(key)
        if isinstance(value, str):
            found.append(value)
        elif isinstance(value, (list, tuple)):
            found.extend(str(v) for v in value)
    # Sorted, de-duplicated, top-level only: dbt paths in this project are
    # top-level directories, and a nested path is still reached by walking its
    # parent.
    top: set[str] = set()
    for path in found:
        head = path.strip("/").split("/")[0]
        if head and head not in ("..", "."):
            top.add(head)
    return sorted(top) or list(DEFAULT_INPUT_DIRS)


def target_path(project: str) -> str:
    """The project's ``target-path``, from dbt_project.yml, default ``target``."""
    return str(_project_yaml(project).get("target-path") or "target")


def manifest_path(project: str) -> str:
    return os.path.join(project, target_path(project), "manifest.json")


# ------------------------------------------------------------- inventory ----

class Inventory:
    """Layer membership, with provenance: which artifact it came from, and why.

    `layers` maps a layer name to a sorted list of model names; `snapshots` is
    the same for the SCD2 layer. `source` is "manifest" or "files" and is
    rendered into every piece of documentation this module produces — a
    fallback count must never read as a manifest-backed one.
    """

    def __init__(self, layers: dict[str, list[str]], snapshots: list[str],
                 project: str, source: str, materialization: dict[str, str],
                 manifest: str | None = None, generated_at: str | None = None,
                 warnings: Iterable[str] = ()):
        self.layers = {k: list(v) for k, v in layers.items()}
        self.snapshots = list(snapshots)
        self.project = project
        self.source = source
        self.materialization = materialization
        self.manifest = manifest
        self.generated_at = generated_at
        self.warnings = list(warnings)

    @property
    def counts(self) -> dict[str, int]:
        out = {layer: len(self.layers.get(layer, ())) for layer in LAYERS}
        out["snapshots"] = len(self.snapshots)
        return out

    @property
    def fresh(self) -> bool:
        """True only when the numbers came from the manifest itself."""
        return self.source == "manifest"

    @property
    def inventory_digest(self) -> str:
        """A stable name for this model set: sha256 over its sorted membership.

        The published provenance must not move when a manifest is merely
        re-written — `metadata.generated_at` is new after every dbt command, and
        a DAG description that carries it makes the serialized DAG (and its
        `dag_version` row) change on a ~30-second parse cadence (t_7d7292c1).
        Naming the artifact by what it CONTAINS keeps the documentation stable
        while still identifying it: adding, removing or renaming a model changes
        the digest, and that is exactly the change that should change the DAG.
        """
        parts = [f"{layer}:{name}"
                 for layer in LAYERS for name in sorted(self.layers.get(layer, ()))]
        parts += [f"snapshot:{name}" for name in sorted(self.snapshots)]
        parts += [f"{layer}<-{self.materialization[layer]}"
                  for layer in LAYERS if layer in self.materialization]
        return hashlib.sha256("\n".join(parts).encode("utf-8")).hexdigest()[:12]

    # -- wording ------------------------------------------------------------
    def _label(self, layer: str) -> str:
        """How this layer is named in prose ('marts' the dir, 'mart' the noun)."""
        return LAYER_LABELS.get(layer, layer)

    def _noun(self, layer: str) -> str:
        """`views` for a view-materialized layer, `tables` for a table one.

        Read from dbt_project.yml's `+materialized` rather than written here,
        so a layer that changes materialization changes the sentence with it.
        """
        kind = self.materialization.get(layer, "")
        return {"view": "views", "table": "tables",
                "incremental": "tables", "ephemeral": "models"}.get(kind, "models")

    def summary(self) -> str:
        """One line: `N <layer> <noun>` per layer, then `N SCD2 snapshots`.

        No count is typed here on purpose: the numbers come from the manifest
        (or from the model files when it is stale), the nouns from each
        layer's `+materialized` in dbt_project.yml, and the layers from
        `LAYERS` — so adding a model, or a whole layer, changes what this
        returns and leaves this docstring true. The worked example this
        replaces had gone stale in both ways at once: its count had drifted
        and it had never grown a clause for the intermediate layer
        (t_a29a9ca1).
        """
        bits = [f"{self.counts[layer]} {self._label(layer)} {self._noun(layer)}"
                for layer in LAYERS]
        bits.append(f"{len(self.snapshots)} SCD2 snapshots")
        return " + ".join(bits)

    def provenance(self) -> str:
        if self.source == "manifest":
            # The digest, NOT generated_at: see the module docstring and
            # inventory_digest. A manifest that was merely rewritten must
            # serialize to the same DAG.
            return f"dbt manifest ({self.manifest}, inventory {self.inventory_digest})"
        return "dbt project files — the manifest is missing or stale (see notes)"

    def notes(self) -> list[str]:
        return list(self.warnings)

    # -- the strings the DAG actually renders --------------------------------
    def _flag(self) -> str:
        """A short marker appended whenever the numbers are not manifest-backed.

        The DAG description is what an operator sees in the UI list and in the
        task log's header; the full notes live in the doc table. A degraded
        inventory has to be visible in BOTH, or the first reader sees a
        confident-looking count with nothing marking it as second-best.
        """
        if self.fresh and not self.warnings:
            return ""
        first = self.warnings[0].split(".")[0] if self.warnings else "degraded"
        return f" [!] {first}"

    def dag_description(self) -> str:
        return (
            "dbt transform grocery raw → staging → snapshots → marts "
            f"({self.summary()}; dbt-resolved deps, counts from the "
            f"{self.provenance()}){self._flag()}"
        )

    def markdown(self) -> str:
        """The full inventory as DAG documentation.

        Every model name, per layer — including the models the removed
        `MART_MODELS` list omitted, which is the entire reason this table
        exists. Nothing here is hand-maintained: a model added to the project
        appears here without anyone touching Python.
        """
        lines = [
            "## dbt model inventory",
            "",
            f"**{self.summary()}**",
            "",
            f"Source: {self.provenance()}.",
            "",
            "Layer sizes come from the dbt manifest (what dbt's own node graph is "
            "built from), falling back to the model files on disk when the "
            "manifest is missing or stale. The lists below are generated from "
            "the same read, so they cannot name a model the project does not "
            "have — or omit one it does.",
        ]
        if self.warnings:
            lines += ["", "### Notes", ""] + [f"- {w}" for w in self.warnings]

        for layer in LAYERS:
            names = self.layers.get(layer, [])
            lines += [
                "",
                f"### {self._label(layer)} — {len(names)} {self._noun(layer)}",
                "",
            ]
            if not names:
                lines.append("_none_")
                continue
            # A markdown table rather than a paragraph: the UI renders one name
            # per row, so a 47-model layer is still readable.
            lines.append("| # | model |")
            lines.append("| ---: | --- |")
            for i, name in enumerate(names, 1):
                lines.append(f"| {i} | `{name}` |")

        if self.snapshots:
            lines += [
                "",
                f"### snapshots — {len(self.snapshots)} SCD2 snapshots",
                "",
            ]
            for i, name in enumerate(self.snapshots, 1):
                lines.append(f"{i}. `{name}`")
        return "\n".join(lines)


# ------------------------------------------------------------- readers ------

def _materialization(project: str) -> dict[str, str]:
    """`+materialized` per layer, from dbt_project.yml ({} when unreadable)."""
    cfg = _project_yaml(project)
    grocery = ((cfg.get("models") or {}).get(_project_name(project)) or {})
    out = {}
    for layer in LAYERS:
        conf = grocery.get(layer) or {}
        if isinstance(conf, dict) and conf.get("+materialized"):
            out[layer] = str(conf["+materialized"])
    return out


def _newer_inputs(project: str, manifest_mtime: float) -> list[str]:
    """Project files dbt reads that are newer than the manifest, sorted.

    Staleness is judged on mtime against the manifest FILE, not on
    `metadata.generated_at`: the two can disagree when a tree is copied into a
    container (a checkout's mtimes are all "now"), and the file mtime is the
    one that answers the question actually being asked — "could the manifest
    have been written from these exact files?".

    Only the directories dbt declares as paths are walked (see input_dirs), so
    editing a file that dbt does not read cannot make a perfectly current
    manifest look stale — which would mean publishing file-derived counts on
    every unrelated edit.
    """
    newer: list[tuple[float, str]] = []
    for top in input_dirs(project):
        base = os.path.join(project, top)
        if not os.path.isdir(base):
            continue
        for root, dirs, files in os.walk(base):
            dirs[:] = [d for d in dirs if d not in SKIP_DIRS]
            for fn in files:
                fp = os.path.join(root, fn)
                try:
                    mtime = os.path.getmtime(fp)
                except OSError:
                    continue
                if mtime > manifest_mtime:
                    newer.append((mtime, os.path.relpath(fp, project)))
    newer.sort(reverse=True)
    return [rel for _, rel in newer]


def read_manifest(path: str) -> dict:
    """Load and sanity-check a manifest. Raises ManifestInvalid, never guesses."""
    if not os.path.exists(path):
        raise ManifestMissing(f"no dbt manifest at {path}")
    try:
        with open(path) as fh:
            manifest = json.load(fh)
    except (OSError, ValueError) as exc:
        raise ManifestInvalid(f"{path} is not readable JSON: {exc}") from exc
    if not isinstance(manifest, dict):
        raise ManifestInvalid(f"{path} is not a dbt manifest (top level is "
                              f"{type(manifest).__name__}, expected object)")
    nodes = manifest.get("nodes")
    if not isinstance(nodes, dict):
        raise ManifestInvalid(f"{path} has no `nodes` map — not a dbt manifest "
                              f"(v{manifest.get('metadata', {}).get('dbt_schema_version')}"
                              " if metadata is readable)")
    return manifest


def inventory_from_manifest(project: str, path: str,
                            warnings: list[str]) -> Inventory:
    manifest = read_manifest(path)
    package = (manifest.get("metadata") or {}).get("project_name")

    layers: dict[str, list[str]] = {layer: [] for layer in LAYERS}
    snapshots: list[str] = []
    for node in (manifest.get("nodes") or {}).values():
        if not isinstance(node, dict):
            continue
        # A disabled node is in the manifest but is NOT part of the node graph
        # dbt will build, so counting it would overstate the project.
        if (node.get("config") or {}).get("enabled") is False:
            continue
        kind = node.get("resource_type")
        name = node.get("name")
        if not name:
            continue
        if kind == "snapshot":
            snapshots.append(name)
            continue
        if kind != "model":
            continue
        if package and node.get("package_name") not in (None, package):
            continue
        layer = (node.get("path") or "").split("/")[0]
        if layer in layers:
            layers[layer].append(name)

    return Inventory(
        layers={k: sorted(v) for k, v in layers.items()},
        snapshots=sorted(snapshots),
        project=project,
        source="manifest",
        materialization=_materialization(project),
        manifest=path,
        generated_at=(manifest.get("metadata") or {}).get("generated_at"),
        warnings=warnings,
    )


def inventory_from_files(project: str, warnings: list[str]) -> Inventory:
    """Layer membership read from the model files themselves.

    The fallback for a missing or stale manifest, and the ONLY source allowed
    to answer when the manifest is absent: the files are the project. It is
    weaker than the manifest in one respect worth stating — it cannot see a
    model that dbt excludes via config (an ephemeral model, a model under a
    disabled path), so a disagreement with the manifest is possible in
    principle. It is used precisely when the manifest cannot be trusted to be
    current, which is the stronger guarantee.
    """
    layers: dict[str, list[str]] = {layer: [] for layer in LAYERS}
    for layer in LAYERS:
        d = os.path.join(project, "models", layer)
        if not os.path.isdir(d):
            continue
        layers[layer] = sorted(
            fn[:-4] for fn in os.listdir(d) if fn.endswith(".sql")
        )
    snap_dir = os.path.join(project, "snapshots")
    snapshots = []
    if os.path.isdir(snap_dir):
        snapshots = sorted(
            fn[:-4] for fn in os.listdir(snap_dir) if fn.endswith(".sql")
        )
    return Inventory(
        layers=layers,
        snapshots=snapshots,
        project=project,
        source="files",
        materialization=_materialization(project),
        warnings=warnings,
    )


def load(project: str | None = None) -> Inventory:
    """The inventory, from the manifest when it can be trusted.

    Never raises for a missing or stale manifest (the DAG must still load, and
    the fallback is labelled); raises InventoryError only when there is nothing
    defensible to report.
    """
    project = project_dir(project)
    if not os.path.isdir(project):
        raise InventoryError(
            f"dbt project not found at {project}. Set DBT_PROJECT_DIR, or run "
            f"where the project is mounted (the DAG reads "
            f"{DEFAULT_PROJECT_DIR} inside the containers)."
        )

    warnings: list[str] = []
    if yaml is None:
        # The wording (views/tables) and the exact set of staleness-walked dirs
        # both come from dbt_project.yml. Without PyYAML we fall back to
        # generic nouns and the default path list, which is correct for this
        # project but assumed rather than read — so say so rather than let the
        # difference pass silently. (Airflow always ships PyYAML, so inside the
        # containers this cannot fire; it fires on a bare host.)
        warnings.append(
            "PyYAML is not installed here, so dbt_project.yml was not read: "
            "layer materialization is assumed (the wording below says 'models') "
            "and staleness is judged over dbt's default input directories."
        )
    path = manifest_path(project)

    try:
        inv = inventory_from_manifest(project, path, warnings)
    except ManifestMissing:
        warnings.append(
            f"No dbt manifest at {path} — dbt has not parsed this project yet. "
            "Counts below are read from the model files instead; run any dbt "
            "command (or `dbt parse`) to make them manifest-backed."
        )
        return inventory_from_files(project, warnings)
    except ManifestInvalid as exc:
        # Deliberately NOT masked by the file fallback: a corrupt artifact is a
        # different failure from an absent one, and reporting file-derived
        # numbers would publish counts as if the pipeline's own view were known
        # good when it demonstrably is not.
        raise InventoryError(
            f"{exc}. Refusing to publish an inventory derived from anything "
            "else — re-run `dbt parse` to regenerate the artifact."
        ) from exc

    newer = _newer_inputs(project, os.path.getmtime(path))
    if newer:
        shown = ", ".join(newer[:MAX_STALE_NAMES])
        more = f" (+{len(newer) - MAX_STALE_NAMES} more)" if len(newer) > MAX_STALE_NAMES else ""
        warnings.append(
            f"Manifest is STALE — {len(newer)} project file(s) are newer than "
            f"it ({shown}{more}). Its counts are not published; these come from "
            "the model files. Re-run `dbt parse` to make them manifest-backed."
        )
        return inventory_from_files(project, warnings)

    if not inv.layers.get("staging") or not inv.layers.get("marts"):
        # NB: append to `inv.warnings`, not to the local `warnings` list. The
        # Inventory took its own copy of that list at construction, so an
        # append here would be discarded and the confident-zero would ship
        # silently — which is exactly what case 10 caught.
        inv.warnings.append(
            f"Manifest reports {len(inv.layers.get('staging', ()))} staging and "
            f"{len(inv.layers.get('marts', ()))} mart models — an empty layer "
            "means the manifest was written from a partial project, so treat "
            "these counts with suspicion."
        )
    return inv


# ------------------------------------------------------------------- cli ----

def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="Report the dbt project's layer inventory from its manifest.")
    ap.add_argument("--project", default=None,
                    help="dbt project dir (default: DBT_PROJECT_DIR, then the "
                         "project next to the deployed dags dir, then "
                         f"{DEFAULT_PROJECT_DIR})")
    ap.add_argument("--json", action="store_true",
                    help="emit the inventory as JSON")
    args = ap.parse_args(argv)

    try:
        inv = load(args.project)
    except InventoryError as exc:
        print(f"INVENTORY UNAVAILABLE: {exc}")
        return 1

    if args.json:
        print(json.dumps({
            "source": inv.source,
            "manifest": inv.manifest,
            "generated_at": inv.generated_at,
            "inventory_digest": inv.inventory_digest,
            "counts": inv.counts,
            "layers": inv.layers,
            "snapshots": inv.snapshots,
            "warnings": inv.warnings,
            "dag_description": inv.dag_description(),
        }, indent=2))
        return 0

    print(inv.summary())
    print(f"source: {inv.provenance()}")
    for w in inv.warnings:
        print(f"NOTE: {w}")
    for layer in LAYERS:
        names = inv.layers.get(layer, [])
        print(f"\n{inv._label(layer)} ({len(names)} {inv._noun(layer)}):")
        for name in names:
            print(f"  {name}")
    if inv.snapshots:
        print(f"\nsnapshots ({len(inv.snapshots)}):")
        for name in inv.snapshots:
            print(f"  {name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
