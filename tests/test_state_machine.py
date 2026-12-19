"""state_machine.json is valid JSON once CloudFormation fills in ${...}, and its transitions lead somewhere."""
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def check(machine):
    states = machine["States"]
    targets = {machine["StartAt"]}
    for state in states.values():
        for node in [state, *state.get("Catch", []), *state.get("Choices", [])]:
            targets |= {node[k] for k in ("Next", "Default") if k in node}
        if "ItemProcessor" in state:
            check(state["ItemProcessor"])
    assert targets == set(states)  # no transition to a missing state, no state that is never reached


def test_state_machine_parses_and_every_transition_exists():
    text = (ROOT / "orchestration/state_machine.json").read_text(encoding="utf-8")
    text = text.replace("${...}", "")  # in the Comment
    template = (ROOT / "infra/template.yaml").read_text(encoding="utf-8")
    substitutions = template.split("DefinitionSubstitutions:")[1].split("\n\n")[0]
    assert set(re.findall(r"\$\{(\w+)\}", text)) == set(re.findall(r"^\s+(\w+): !Ref", substitutions, re.M))
    check(json.loads(re.sub(r"\$\{\w+\}", "1", text)))
