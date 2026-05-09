#!/usr/bin/env python3
"""Report configured mutation families for the semantic-validation study."""

from _toolchain import ROOT, ensure_toolchain, load_yaml, print_json


def main() -> None:
    ensure_toolchain()
    mutation_config = ROOT / "configs" / "mutation_families.yaml"
    config = load_yaml(mutation_config)
    families = config.get("mutation_families", [])
    print_json({"mutation_config": str(mutation_config), "family_count": len(families), "families": families})


if __name__ == "__main__":
    main()
