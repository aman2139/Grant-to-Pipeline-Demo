"""Smoke test for llm.py: one generate, one generate_json, one research call."""
from pydantic import BaseModel

import llm


class Capital(BaseModel):
    country: str
    capital: str
    population_estimate: int


def main() -> None:
    print("=== generate ===")
    text = llm.generate("Name one US state capital in exactly three words total.")
    print(text)

    print("\n=== generate_json ===")
    obj = llm.generate_json(
        "Give me France's capital and a rough current population estimate.",
        Capital,
    )
    print(obj)
    assert isinstance(obj, Capital)
    assert obj.capital

    print("\n=== research ===")
    findings = llm.research("Terre Haute Indiana school district safety")
    print("text:", findings["text"][:500])
    print("sources:")
    for url in findings["sources"]:
        print(" -", url)
    assert findings["sources"], "expected at least one grounding source"

    print("\nAll checks passed.")


if __name__ == "__main__":
    main()
