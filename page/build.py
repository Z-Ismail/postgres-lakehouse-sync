"""Builds the page from the recorded results. Usage: python page/build.py > page/index.html"""

import json
import pathlib
import sys

here = pathlib.Path(__file__).parent
results = {r.get("fault"): r for r in json.loads((here / "../results/faults.json").read_text())}

STORY = {
    "A table emptied in Postgres": (
        "Empty a table", "Someone empties the payments table in Postgres.",
        "Debezium leaves this kind of change out unless it’s told not to, so nothing is sent.",
        "<strong>Everything still looks healthy.</strong> Debezium is running, with no errors."
        " The copy keeps every old payment."),
    "Lost its place, copied everything again": (
        "Lose its place", "Debezium loses its place in Postgres’s log.",
        "50 orders are deleted while it’s down. It recovers by copying every table again.",
        "<strong>It goes back to “running”.</strong> But a fresh copy only brings rows that"
        " exist. Nothing says which ones have gone."),
    "One price changed in the copy": (
        "Change one price", "One price changes in the copy, by a penny.",
        "It should be £{postgres}. The copy now says £{copy}.",
        "<strong>Counting rows can’t see this.</strong> Both sides still have the same number."),
    "One row lost, another left behind": (
        "Lose one, keep one", "One order goes missing from the copy, and a stray one appears.",
        "One mistake hides the other.",
        "<strong>Counting rows can’t see this either.</strong> One missing and one extra still"
        " add up to the same total."),
    "One row copied twice": (
        "Copy a row twice", "One order ends up in the copy twice.",
        "Any report that adds up orders now counts it two times.",
        "<strong>Nothing raises an error.</strong> Iceberg doesn’t enforce unique keys, so two"
        " rows with the same number are allowed."),
    "Changes discarded before they were read": (
        "Lose the queue", "Kafka throws changes away before they’re read.",
        "The writer was down for too long. 30 orders were changed and 10 deleted in that time.",
        "<strong>The writer starts again and carries on.</strong> It notes the gap, but can’t"
        " know what was in it."),
    "Rows deleted from the copy": (
        "Delete from the copy", "Someone deletes 40 orders from the copy by hand.",
        "Postgres still has them.",
        "<strong>Debezium has nothing to report.</strong> It only watches Postgres."),
}
ORDER = list(STORY)
KIND = {"missing": "missing from the copy", "leftover": "gone from Postgres but still in the copy",
        "different": "different", "repeated": "in the copy twice"}


def steps(r):
    out = []
    for i, s in enumerate(r["steps"]):
        size = s["block_size"]
        if i == 0:
            within, parent = min(64, s["compared"]), 0
        else:
            big = r["steps"][i - 1]["block_size"]
            parent = r["steps"][i - 1]["blocks"][0] * big // size
            within = min(64, -(-big // size))
        bad = [b - parent for b in s["blocks"] if 0 <= b - parent < within]
        out.append({"within": within, "size": size, "differ": s["differ"], "bad": bad})
    return out


def replay(r):
    name, broke, story, green = STORY[r["fault"]]
    story = story.format(**r.get("example", {"postgres": "", "copy": ""}))
    ex, sample = r["examples"], []
    for i in ex["missing"][:12]:
        sample.append({"pg": f"#{i}", "copy": None})
    for i in ex["leftover"][:12]:
        sample.append({"pg": None, "copy": f"#{i}"})
    for i in ex["different"][:12]:
        e = r.get("example")
        sample.append({"pg": f"£{e['postgres']}" if e else f"#{i}",
                       "copy": f"£{e['copy']}" if e else f"#{i}"})
    for i in ex.get("repeated", [])[:12]:
        sample.append({"pg": f"#{i}", "copy": f"#{i} twice"})
    kinds = ", ".join(f"{n:,} {KIND[k]}" for k, n in r["found"].items() if n)
    return {"name": name, "break": broke, "story": story, "green": green, "kinds": kinds + ".",
            "steps": steps(r), "pg": r["source_rows"], "copy": r["copy_rows"], **r["found"],
            "find": r["seconds_to_find"], "debezium": r["health_shown"]["debezium"],
            "sample": sample[:12]}


def row(r):
    wrong = sum(r["found"].values())
    counted = "Noticed" if r["row_count_would_notice"] else "Missed it"
    if not wrong:
        return [r["fault"], "0", "Agreed",
                "Table stopped, then caught up" if "while_stopped" in r else "No false alarm",
                f"{r['seconds_to_find']:.0f} s"]
    return [r["fault"], f"{wrong:,}", counted, "Exact rows, then fixed",
            f"{r['seconds_to_find']:.0f} s"]


calm = results["Nothing goes wrong"]
broken = [r for n, r in results.items() if n != "Nothing goes wrong"]
assert all(r["pass"] for r in results.values()), "never publish a run with a failure hidden"
data = {
    "faults": [replay(results[n]) for n in ORDER],
    "table": [row(results[n]) for n in [*ORDER, *(r["fault"] for r in broken
                                                  if r["fault"] not in ORDER)]],
    "nums": json.loads((here / "numbers.json").read_text()),
}
html = (here / "template.html").read_text()
text = json.loads((here / "text.json").read_text())
text["HERO"] = f"{sum(results['A table emptied in Postgres']['found'].values()):,}"
for key, value in text.items():
    html = html.replace(f"@{key}@", value)
packed = json.dumps(data, ensure_ascii=False).replace("<", "\\u003c")
sys.stdout.write(html.replace("@DATA@", packed))
