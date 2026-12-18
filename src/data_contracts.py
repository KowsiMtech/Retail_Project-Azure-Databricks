"""Versioned source data contracts and schema compatibility validation."""

import argparse
import re
import subprocess

from dataclasses import dataclass
from pathlib import Path

import yaml


DATASETS = {
    "customers",
    "products",
    "sales",
}

SUPPORTED_TYPES = {
    "int",
    "bigint",
    "string",
    "double",
    "date",
    "timestamp",
    "boolean",
    "float",
    "smallint",
    "tinyint",
}

VERSION_PATTERN = re.compile(
    r"^(0|[1-9]\d*)\."
    r"(0|[1-9]\d*)\."
    r"(0|[1-9]\d*)$"
)

CONTRACT_ROOT = Path(__file__).resolve().parents[1] / "contracts"


class ContractError(ValueError):
    """Raised when a data contract violates the contract policy."""


class UniqueKeyLoader(yaml.SafeLoader):
    """Reject duplicate YAML mapping keys."""


def construct_unique_mapping(loader, node):
    mapping = {}

    for key_node, value_node in node.value:
        key = loader.construct_object(key_node)

        if key in mapping:
            raise ContractError(
                f"Duplicate YAML key: {key}"
            )

        mapping[key] = loader.construct_object(
            value_node
        )

    return mapping


UniqueKeyLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
    construct_unique_mapping,
)


@dataclass(frozen=True, order=True)
class Version:
    major: int
    minor: int
    patch: int

    @classmethod
    def parse(cls, value):
        if not isinstance(value, str):
            raise ContractError(
                f"Invalid semantic version: {value}"
            )

        match = VERSION_PATTERN.fullmatch(value)

        if not match:
            raise ContractError(
                f"Invalid semantic version: {value}"
            )

        return cls(
            *map(int, match.groups())
        )

    def __str__(self):
        return (
            f"{self.major}."
            f"{self.minor}."
            f"{self.patch}"
        )


@dataclass(frozen=True)
class ContractField:
    name: str
    data_type: str
    required: bool
    description: str


@dataclass(frozen=True)
class DataContract:
    dataset: str
    version: Version
    description: str
    source_format: str
    schema_evolution_mode: str
    primary_key: tuple
    fields: tuple


def parse_yaml(text, label):
    """Load YAML while rejecting duplicate mapping keys."""

    try:
        data = yaml.load(
            text,
            Loader=UniqueKeyLoader,
        )

    except (yaml.YAMLError, ContractError) as exc:
        raise ContractError(
            f"Invalid YAML: {label}: {exc}"
        ) from exc

    if not isinstance(data, dict):
        raise ContractError(
            f"Expected YAML mapping: {label}"
        )

    return data


def load_yaml(path):
    path = Path(path)

    if not path.is_file():
        raise ContractError(
            f"Missing contract file: {path}"
        )

    return parse_yaml(
        path.read_text(encoding="utf-8"),
        str(path),
    )


def require_keys(data, expected, label):
    if not isinstance(data, dict):
        raise ContractError(
            f"Expected mapping: {label}"
        )

    missing = expected - set(data)
    unexpected = set(data) - expected

    if missing or unexpected:
        raise ContractError(
            f"Invalid properties in {label}: "
            f"missing={sorted(missing)}, "
            f"unexpected={sorted(unexpected)}"
        )


def require_text(value, label):
    if (
        not isinstance(value, str)
        or not value.strip()
    ):
        raise ContractError(
            f"Invalid text property: {label}"
        )

    return value


def parse_contract(data):
    """Validate and convert a YAML contract."""

    require_keys(
        data,
        {
            "dataset",
            "version",
            "description",
            "source",
            "primary_key",
            "fields",
        },
        "contract",
    )

    dataset = data["dataset"]

    if dataset not in DATASETS:
        raise ContractError(
            f"Unsupported dataset: {dataset}"
        )

    version = Version.parse(
        data["version"]
    )

    description = require_text(
        data["description"],
        "contract description",
    )

    source = data["source"]

    require_keys(
        source,
        {
            "format",
            "schema_evolution_mode",
        },
        "source",
    )

    if source["format"] != "json":
        raise ContractError(
            "Only JSON source contracts are supported"
        )

    if source["schema_evolution_mode"] != "rescue":
        raise ContractError(
            "Source schema evolution must use rescue"
        )

    raw_fields = data["fields"]

    if (
        not isinstance(raw_fields, list)
        or not raw_fields
    ):
        raise ContractError(
            "Contract fields must be a non-empty list"
        )

    fields = []
    seen = set()

    for item in raw_fields:
        require_keys(
            item,
            {
                "name",
                "type",
                "required",
                "description",
            },
            "field",
        )

        name = require_text(
            item["name"],
            "field name",
        )

        if not re.fullmatch(
            r"[A-Za-z][A-Za-z0-9_]*",
            name,
        ):
            raise ContractError(
                f"Invalid field name: {name}"
            )

        if name.casefold() in seen:
            raise ContractError(
                f"Duplicate field: {name}"
            )

        seen.add(name.casefold())

        data_type = item["type"]

        if data_type not in SUPPORTED_TYPES:
            raise ContractError(
                f"Unsupported data type: {data_type}"
            )

        if type(item["required"]) is not bool:
            raise ContractError(
                f"Required must be boolean: {name}"
            )

        fields.append(
            ContractField(
                name=name,
                data_type=data_type,
                required=item["required"],
                description=require_text(
                    item["description"],
                    f"{name} description",
                ),
            )
        )

    primary_key = data["primary_key"]

    if (
        not isinstance(primary_key, list)
        or not primary_key
        or not all(
            isinstance(key, str)
            for key in primary_key
        )
    ):
        raise ContractError(
            "Invalid primary key definition"
        )

    if len(primary_key) != len(set(primary_key)):
        raise ContractError(
            "Duplicate primary key fields"
        )

    field_map = {
        field.name: field
        for field in fields
    }

    for key in primary_key:
        if key not in field_map:
            raise ContractError(
                f"Unknown primary key field: {key}"
            )

        if not field_map[key].required:
            raise ContractError(
                f"Primary key must be required: {key}"
            )

    return DataContract(
        dataset=dataset,
        version=version,
        description=description,
        source_format=source["format"],
        schema_evolution_mode=source[
            "schema_evolution_mode"
        ],
        primary_key=tuple(primary_key),
        fields=tuple(fields),
    )


def load_contract(path):
    """Load a contract and validate its filename."""

    path = Path(path)

    contract = parse_contract(
        load_yaml(path)
    )

    expected_name = (
        f"v{contract.version}.yaml"
    )

    if path.name != expected_name:
        raise ContractError(
            f"Contract filename must be "
            f"{expected_name}: {path}"
        )

    if path.parent.name != contract.dataset:
        raise ContractError(
            f"Dataset directory mismatch: {path}"
        )

    return contract


def load_active_versions(root=CONTRACT_ROOT):
    """Load active versions for all supported datasets."""

    data = load_yaml(
        Path(root) / "active.yaml"
    )

    require_keys(
        data,
        {"active_contracts"},
        "active contracts",
    )

    active = data["active_contracts"]

    require_keys(
        active,
        DATASETS,
        "active dataset versions",
    )

    return {
        dataset: Version.parse(version)
        for dataset, version in active.items()
    }


def compatibility(previous, current):
    """Classify changes using conservative schema compatibility."""

    if previous.dataset != current.dataset:
        raise ContractError(
            "Cannot compare different datasets"
        )

    old = {
        field.name: field
        for field in previous.fields
    }

    new = {
        field.name: field
        for field in current.fields
    }

    breaking = []
    compatible = []

    if previous.primary_key != current.primary_key:
        breaking.append(
            "Primary key changed"
        )

    if (
        previous.source_format
        != current.source_format
    ):
        breaking.append(
            "Source format changed"
        )

    if (
        previous.schema_evolution_mode
        != current.schema_evolution_mode
    ):
        breaking.append(
            "Schema evolution mode changed"
        )

    for name in sorted(old.keys() - new.keys()):
        breaking.append(
            f"Field removed: {name}"
        )

    for name in sorted(new.keys() - old.keys()):
        if new[name].required:
            breaking.append(
                f"Required field added: {name}"
            )
        else:
            compatible.append(
                f"Optional field added: {name}"
            )

    for name in sorted(old.keys() & new.keys()):
        before = old[name]
        after = new[name]

        if before.data_type != after.data_type:
            breaking.append(
                f"Data type changed: {name}"
            )

        if not before.required and after.required:
            breaking.append(
                f"Field became required: {name}"
            )

        elif before.required and not after.required:
            compatible.append(
                f"Field became optional: {name}"
            )

    if breaking:
        return "major", breaking + compatible

    if compatible:
        return "minor", compatible

    return "patch", [
        "No incompatible schema changes"
    ]


def validate_version_transition(previous, current):
    """Ensure each contract uses the required version increment."""

    change, reasons = compatibility(
        previous,
        current,
    )

    old = previous.version
    new = current.version

    expected = {
        "major": Version(
            old.major + 1, 0, 0
        ),
        "minor": Version(
            old.major, old.minor + 1, 0
        ),
        "patch": Version(
            old.major, old.minor, old.patch + 1
        ),
    }[change]

    if new != expected:
        raise ContractError(
            f"{current.dataset}: {old} -> {new} "
            f"requires {change} version {expected}. "
            f"Changes: {reasons}"
        )

    return change, reasons


def validate_runtime_schema(contract):
    """Compare active contracts with the actual ingestion schema."""

    from src.autoloader import source_schema

    actual = {
        field.name: field.dataType.simpleString()
        for field in source_schema(
            contract.dataset
        ).fields
    }

    expected = {
        field.name: field.data_type
        for field in contract.fields
    }

    if expected != actual:
        raise ContractError(
            f"Active contract does not match "
            f"runtime schema: {contract.dataset}. "
            f"Expected={expected}, actual={actual}"
        )


def validate_required_fields(contract):
    """Ensure logical required fields match baseline DQ rules."""

    from src.migrations import DQ_BASELINE_RULES

    required_by_dq = {
        definition[1]
        for definition in DQ_BASELINE_RULES.values()
        if (
            definition[0] == contract.dataset
            and definition[2] == "NOT_NULL"
        )
    }

    required_by_contract = {
        field.name
        for field in contract.fields
        if field.required
    }

    if required_by_contract != required_by_dq:
        raise ContractError(
            f"Required field mismatch: "
            f"{contract.dataset}. "
            f"Contract={sorted(required_by_contract)}, "
            f"DQ={sorted(required_by_dq)}"
        )


def validate_repository(root=CONTRACT_ROOT):
    """Validate all contract versions and active runtime schemas."""

    root = Path(root)

    active = load_active_versions(root)

    contracts = {}

    for dataset in sorted(DATASETS):
        directory = root / dataset

        if not directory.is_dir():
            raise ContractError(
                f"Missing dataset contracts: {dataset}"
            )

        versions = sorted(
            (
                load_contract(path)
                for path in directory.glob("*.yaml")
            ),
            key=lambda contract: contract.version,
        )

        if not versions:
            raise ContractError(
                f"No contracts found: {dataset}"
            )

        if versions[0].version != Version(1, 0, 0):
            raise ContractError(
                f"Initial version must be 1.0.0: "
                f"{dataset}"
            )

        for previous, current in zip(
            versions,
            versions[1:],
        ):
            validate_version_transition(
                previous,
                current,
            )

        matching = [
            contract
            for contract in versions
            if contract.version == active[dataset]
        ]

        if len(matching) != 1:
            raise ContractError(
                f"Active contract not found: "
                f"{dataset} {active[dataset]}"
            )

        contract = matching[0]

        validate_runtime_schema(contract)
        validate_required_fields(contract)

        contracts[dataset] = contract

    return contracts


def git_output(repo, *args):
    """Read Git repository metadata."""

    try:
        result = subprocess.run(
            ["git", *args],
            cwd=repo,
            check=True,
            capture_output=True,
            text=True,
        )

    except subprocess.CalledProcessError as exc:
        raise ContractError(
            f"Git contract validation failed: "
            f"{exc.stderr.strip()}"
        ) from exc

    return result.stdout


def validate_published_versions(repo, base_ref):
    """Prevent modification or removal of published contracts."""

    repo = Path(repo)

    files = git_output(
        repo,
        "ls-tree",
        "-r",
        "--name-only",
        base_ref,
        "--",
        "contracts",
    ).splitlines()

    for filename in files:
        path = Path(filename)

        if (
            path.name == "active.yaml"
            or path.suffix != ".yaml"
        ):
            continue

        current = repo / path

        if not current.is_file():
            raise ContractError(
                f"Published contract removed: {filename}"
            )

        published = git_output(
            repo,
            "show",
            f"{base_ref}:{filename}",
        )

        previous = parse_yaml(
            published,
            filename,
        )

        actual = load_yaml(current)

        if previous != actual:
            raise ContractError(
                f"Published contract modified: "
                f"{filename}. Create a new version."
            )


def validate_active_transitions(
    repo,
    base_ref,
    allow_breaking=False,
):
    """Validate active-version promotion against the Git baseline."""

    repo = Path(repo)

    files = git_output(
        repo,
        "ls-tree",
        "-r",
        "--name-only",
        base_ref,
        "--",
        "contracts/active.yaml",
    ).splitlines()

    if not files:
        return

    published = parse_yaml(
        git_output(
            repo,
            "show",
            f"{base_ref}:contracts/active.yaml",
        ),
        "published active contracts",
    )

    active = load_active_versions(
        repo / "contracts"
    )

    for dataset in sorted(DATASETS):
        old_version = Version.parse(
            published["active_contracts"][dataset]
        )

        new_version = active[dataset]

        if new_version < old_version:
            raise ContractError(
                f"Active contract downgrade: "
                f"{dataset}"
            )

        if new_version == old_version:
            continue

        old = load_contract(
            repo
            / "contracts"
            / dataset
            / f"v{old_version}.yaml"
        )

        new = load_contract(
            repo
            / "contracts"
            / dataset
            / f"v{new_version}.yaml"
        )

        change, reasons = compatibility(
            old,
            new,
        )

        breaking = (
            change == "major"
            or new_version.major > old_version.major
        )

        if breaking and not allow_breaking:
            raise ContractError(
                f"Breaking contract promotion blocked: "
                f"{dataset} "
                f"{old_version} -> {new_version}. "
                f"Changes: {reasons}"
            )


def main():
    parser = argparse.ArgumentParser(
        description="Validate versioned data contracts"
    )

    parser.add_argument(
        "--root",
        type=Path,
        default=CONTRACT_ROOT,
    )

    parser.add_argument(
        "--base-ref",
        help="Published Git baseline for comparison",
    )

    parser.add_argument(
        "--allow-breaking",
        action="store_true",
        help="Explicitly allow breaking contract promotion",
    )

    args = parser.parse_args()

    if args.allow_breaking and not args.base_ref:
        parser.error(
            "--allow-breaking requires --base-ref"
        )

    contracts = validate_repository(
        args.root
    )

    if args.base_ref:
        repo = args.root.resolve().parent

        validate_published_versions(
            repo,
            args.base_ref,
        )

        validate_active_transitions(
            repo,
            args.base_ref,
            allow_breaking=args.allow_breaking,
        )

    for dataset, contract in contracts.items():
        print(
            f"PASS: {dataset} "
            f"v{contract.version}"
        )

    print(
        "All data contract validations passed"
    )


if __name__ == "__main__":
    main()