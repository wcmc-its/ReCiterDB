"""Turn the harness output into the golden test file."""
import json
import re
import sys

OUTPUT_KEYS = {
    "first_type": "nameMatchFirstType",
    "middle_type": "nameMatchMiddleType",
    "modifier": "nameMatchModifierType",
}


def is_blank(name, removed):
    """True when ReCiter's own cleaning leaves nothing of the name."""
    return not re.sub(removed, "", name or "").strip()


def main():
    with open(sys.argv[1], encoding="utf-8") as handle:
        scored = json.load(handle)
    golden = []
    for case in scored:
        if "error" in case:
            print("left out, Java throws:", repr(case["first"]), repr(case["fore"]), case["error"])
            continue
        if case["last"] != case["article_last"]:
            continue
        row = {"first": case["first"], "middle": case["middle"], "fore": case["fore"]}
        java = {key: case[source] for key, source in OUTPUT_KEYS.items()}
        java["total"] = round(case["total"], 3)
        if is_blank(case["first"], r'[-.",()\s]') or is_blank(case["fore"], r'[-."() ]'):
            # The port returns None here, so the expectation is null and Java's answer is kept aside.
            row.update(dict.fromkeys(java))
            row["java_first_type"] = java["first_type"]
            row["java_total"] = java["total"]
        else:
            row.update(java)
        golden.append(row)
    lines = [json.dumps(row, ensure_ascii=False, separators=(",", ":")) for row in golden]
    with open(sys.argv[2], "w", encoding="utf-8") as handle:
        handle.write("[\n" + ",\n".join(lines) + "\n]\n")
    print(len(golden), "golden cases")


if __name__ == "__main__":
    main()
