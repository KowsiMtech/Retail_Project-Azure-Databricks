"""Tests for versioned data contracts and compatibility enforcement."""

from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import pytest

from src.data_contracts import (
    CONTRACT_ROOT,
    ContractError,
    ContractField,
    Version,
    compatibility,
    load_active_versions,
    load_contract,
    load_yaml,
    parse_contract,
    parse_yaml,
    validate_active_transitions,
    validate_published_versions,
    validate_repository,
    validate_required_fields,
    validate_runtime_schema,
    validate_version_transition,
)


@pytest.fixture
def customer_contract():
    return load_contract(
        CONTRACT_ROOT / "customers" / "v1.0.0.yaml"
    )


@pytest.fixture
def optional_field():
    return ContractField(
        name="PhoneNumber",
        data_type="string",
        required=False,
        description="Optional customer phone number.",
    )


# =====================================================
# Semantic versioning
# =====================================================


@pytest.mark.parametrize(
    "value,expected",
    [
        ("1.0.0", Version(1, 0, 0)),
        ("1.2.3", Version(1, 2, 3)),
        ("2.0.0", Version(2, 0, 0)),
    ],
)
def test_valid_versions(value, expected):
    assert Version.parse(value) == expected
    assert str(expected) == value


@pytest.mark.parametrize(
    "value",
    [
        "1",
        "1.0",
        "v1.0.0",
        "01.0.0",
        "1.0.0-beta",
        "-1.0.0",
        None,
        1,
    ],
)
def test_invalid_versions(value):
    with pytest.raises(ContractError):
        Version.parse(value)


def test_version_ordering():
    assert Version(1, 9, 0) < Version(2, 0, 0)
    assert Version(1, 2, 0) < Version(1, 10, 0)


# =====================================================
# YAML and contract structure
# =====================================================


def test_duplicate_yaml_keys_rejected():
    with pytest.raises(ContractError):
        parse_yaml(
            "dataset: customers\ndataset: products",
            "duplicate.yaml",
        )


def test_invalid_yaml_rejected():
    with pytest.raises(ContractError):
        parse_yaml(
            "fields: [",
            "invalid.yaml",
        )


def test_non_mapping_yaml_rejected():
    with pytest.raises(ContractError):
        parse_yaml(
            "- customers\n- products",
            "invalid.yaml",
        )


def test_missing_contract_file(tmp_path):
    with pytest.raises(ContractError):
        load_yaml(tmp_path / "missing.yaml")


@pytest.fixture
def customer_yaml():
    return load_yaml(
        CONTRACT_ROOT / "customers" / "v1.0.0.yaml"
    )


def test_missing_contract_property(customer_yaml):
    del customer_yaml["version"]

    with pytest.raises(ContractError):
        parse_contract(customer_yaml)


def test_unknown_contract_property(customer_yaml):
    customer_yaml["unexpected"] = True

    with pytest.raises(ContractError):
        parse_contract(customer_yaml)


def test_invalid_dataset(customer_yaml):
    customer_yaml["dataset"] = "unknown"

    with pytest.raises(ContractError):
        parse_contract(customer_yaml)


def test_duplicate_fields(customer_yaml):
    customer_yaml["fields"].append(
        customer_yaml["fields"][0].copy()
    )

    with pytest.raises(ContractError):
        parse_contract(customer_yaml)


def test_case_insensitive_duplicate_fields(customer_yaml):
    duplicate = customer_yaml["fields"][0].copy()
    duplicate["name"] = duplicate["name"].lower()

    customer_yaml["fields"].append(duplicate)

    with pytest.raises(ContractError):
        parse_contract(customer_yaml)


def test_invalid_data_type(customer_yaml):
    customer_yaml["fields"][0]["type"] = "unknown"

    with pytest.raises(ContractError):
        parse_contract(customer_yaml)


def test_required_must_be_boolean(customer_yaml):
    customer_yaml["fields"][0]["required"] = "true"

    with pytest.raises(ContractError):
        parse_contract(customer_yaml)


def test_unknown_primary_key(customer_yaml):
    customer_yaml["primary_key"] = ["UnknownID"]

    with pytest.raises(ContractError):
        parse_contract(customer_yaml)


def test_primary_key_must_be_required(customer_yaml):
    customer_yaml["fields"][0]["required"] = False

    with pytest.raises(ContractError):
        parse_contract(customer_yaml)


def test_duplicate_primary_key(customer_yaml):
    customer_yaml["primary_key"] = [
        "CustomerID",
        "CustomerID",
    ]

    with pytest.raises(ContractError):
        parse_contract(customer_yaml)


def test_invalid_source_format(customer_yaml):
    customer_yaml["source"]["format"] = "csv"

    with pytest.raises(ContractError):
        parse_contract(customer_yaml)


def test_invalid_schema_evolution_mode(customer_yaml):
    customer_yaml["source"][
        "schema_evolution_mode"
    ] = "addNewColumns"

    with pytest.raises(ContractError):
        parse_contract(customer_yaml)


# =====================================================
# Compatibility classification
# =====================================================


def test_description_change_is_patch(customer_contract):
    updated = replace(
        customer_contract,
        version=Version(1, 0, 1),
        description="Updated description.",
    )

    change, _ = validate_version_transition(
        customer_contract,
        updated,
    )

    assert change == "patch"


def test_optional_field_addition_is_minor(
    customer_contract,
    optional_field,
):
    updated = replace(
        customer_contract,
        version=Version(1, 1, 0),
        fields=customer_contract.fields + (
            optional_field,
        ),
    )

    change, _ = validate_version_transition(
        customer_contract,
        updated,
    )

    assert change == "minor"


def test_required_field_addition_is_major(
    customer_contract,
    optional_field,
):
    updated = replace(
        customer_contract,
        version=Version(2, 0, 0),
        fields=customer_contract.fields + (
            replace(optional_field, required=True),
        ),
    )

    change, _ = validate_version_transition(
        customer_contract,
        updated,
    )

    assert change == "major"


def test_field_removal_is_major(customer_contract):
    updated = replace(
        customer_contract,
        version=Version(2, 0, 0),
        fields=tuple(
            field
            for field in customer_contract.fields
            if field.name != "City"
        ),
    )

    change, _ = validate_version_transition(
        customer_contract,
        updated,
    )

    assert change == "major"


def test_data_type_change_is_major(customer_contract):
    updated = replace(
        customer_contract,
        version=Version(2, 0, 0),
        fields=tuple(
            replace(field, data_type="bigint")
            if field.name == "CustomerID"
            else field
            for field in customer_contract.fields
        ),
    )

    change, _ = validate_version_transition(
        customer_contract,
        updated,
    )

    assert change == "major"


def test_optional_to_required_is_major(customer_contract):
    updated = replace(
        customer_contract,
        fields=tuple(
            replace(field, required=True)
            if field.name == "BatchID"
            else field
            for field in customer_contract.fields
        ),
    )

    change, _ = compatibility(
        customer_contract,
        updated,
    )

    assert change == "major"


def test_required_to_optional_is_minor(customer_contract):
    updated = replace(
        customer_contract,
        fields=tuple(
            replace(field, required=False)
            if field.name == "City"
            else field
            for field in customer_contract.fields
        ),
    )

    change, _ = compatibility(
        customer_contract,
        updated,
    )

    assert change == "minor"


def test_primary_key_change_is_major(customer_contract):
    updated = replace(
        customer_contract,
        primary_key=("CustomerID", "Email"),
    )

    change, _ = compatibility(
        customer_contract,
        updated,
    )

    assert change == "major"


def test_incorrect_minor_version_rejected(
    customer_contract,
    optional_field,
):
    updated = replace(
        customer_contract,
        version=Version(1, 0, 1),
        fields=customer_contract.fields + (
            optional_field,
        ),
    )

    with pytest.raises(ContractError):
        validate_version_transition(
            customer_contract,
            updated,
        )


def test_breaking_change_with_minor_version_rejected(
    customer_contract,
):
    updated = replace(
        customer_contract,
        version=Version(1, 1, 0),
        fields=tuple(
            field
            for field in customer_contract.fields
            if field.name != "City"
        ),
    )

    with pytest.raises(ContractError):
        validate_version_transition(
            customer_contract,
            updated,
        )


def test_same_version_transition_rejected(customer_contract):
    with pytest.raises(ContractError):
        validate_version_transition(
            customer_contract,
            customer_contract,
        )


# =====================================================
# Runtime schema and DQ alignment
# =====================================================


@pytest.mark.parametrize(
    "dataset",
    ["customers", "products", "sales"],
)
def test_active_contract_matches_runtime_schema(dataset):
    active = load_active_versions()

    contract = load_contract(
        CONTRACT_ROOT
        / dataset
        / f"v{active[dataset]}.yaml"
    )

    validate_runtime_schema(contract)


@pytest.mark.parametrize(
    "dataset",
    ["customers", "products", "sales"],
)
def test_active_contract_matches_required_dq_fields(dataset):
    active = load_active_versions()

    contract = load_contract(
        CONTRACT_ROOT
        / dataset
        / f"v{active[dataset]}.yaml"
    )

    validate_required_fields(contract)


def test_runtime_schema_mismatch_rejected(
    customer_contract,
    optional_field,
):
    updated = replace(
        customer_contract,
        fields=customer_contract.fields + (
            optional_field,
        ),
    )

    with pytest.raises(ContractError):
        validate_runtime_schema(updated)


def test_required_field_mismatch_rejected(customer_contract):
    updated = replace(
        customer_contract,
        fields=tuple(
            replace(field, required=False)
            if field.name == "City"
            else field
            for field in customer_contract.fields
        ),
    )

    with pytest.raises(ContractError):
        validate_required_fields(updated)


def test_complete_contract_repository():
    contracts = validate_repository()

    assert set(contracts) == {
        "customers",
        "products",
        "sales",
    }


# =====================================================
# Published contract immutability
# =====================================================


def test_published_contract_unchanged():
    filename = "contracts/customers/v1.0.0.yaml"

    original = (
        CONTRACT_ROOT.parent / filename
    ).read_text(encoding="utf-8")

    with patch(
        "src.data_contracts.git_output",
        side_effect=[filename, original],
    ):
        validate_published_versions(
            CONTRACT_ROOT.parent,
            "origin/main",
        )


def test_published_contract_modification_rejected():
    filename = "contracts/customers/v1.0.0.yaml"

    original = (
        CONTRACT_ROOT.parent / filename
    ).read_text(encoding="utf-8")

    modified = original.replace(
        "Customer master data ingestion contract.",
        "Different published description.",
    )

    with patch(
        "src.data_contracts.git_output",
        side_effect=[filename, modified],
    ):
        with pytest.raises(ContractError):
            validate_published_versions(
                CONTRACT_ROOT.parent,
                "origin/main",
            )


def test_published_contract_deletion_rejected(tmp_path):
    filename = "contracts/customers/v1.0.0.yaml"

    with patch(
        "src.data_contracts.git_output",
        return_value=filename,
    ):
        with pytest.raises(ContractError):
            validate_published_versions(
                tmp_path,
                "origin/main",
            )


def test_initial_contract_publication_allowed(tmp_path):
    with patch(
        "src.data_contracts.git_output",
        return_value="",
    ):
        validate_published_versions(
            tmp_path,
            "origin/main",
        )


# =====================================================
# Active version promotion
# =====================================================


def test_initial_active_versions_allowed(tmp_path):
    with patch(
        "src.data_contracts.git_output",
        return_value="",
    ):
        validate_active_transitions(
            tmp_path,
            "origin/main",
        )


def test_active_version_downgrade_rejected():
    published = """
active_contracts:
  customers: "2.0.0"
  products: "1.0.0"
  sales: "1.0.0"
"""

    with (
        patch(
            "src.data_contracts.git_output",
            side_effect=[
                "contracts/active.yaml",
                published,
            ],
        ),
        patch(
            "src.data_contracts.load_active_versions",
            return_value={
                "customers": Version(1, 0, 0),
                "products": Version(1, 0, 0),
                "sales": Version(1, 0, 0),
            },
        ),
    ):
        with pytest.raises(ContractError):
            validate_active_transitions(
                Path("."),
                "origin/main",
            )


@pytest.mark.parametrize(
    "allow_breaking",
    [False, True],
)
def test_breaking_promotion_requires_override(
    customer_contract,
    allow_breaking,
):
    published = """
active_contracts:
  customers: "1.0.0"
  products: "1.0.0"
  sales: "1.0.0"
"""

    updated = replace(
        customer_contract,
        version=Version(2, 0, 0),
        fields=tuple(
            field
            for field in customer_contract.fields
            if field.name != "City"
        ),
    )

    with (
        patch(
            "src.data_contracts.git_output",
            side_effect=[
                "contracts/active.yaml",
                published,
            ],
        ),
        patch(
            "src.data_contracts.load_active_versions",
            return_value={
                "customers": Version(2, 0, 0),
                "products": Version(1, 0, 0),
                "sales": Version(1, 0, 0),
            },
        ),
        patch(
            "src.data_contracts.load_contract",
            side_effect=[
                customer_contract,
                updated,
            ],
        ),
    ):
        if allow_breaking:
            validate_active_transitions(
                Path("."),
                "origin/main",
                allow_breaking=True,
            )
        else:
            with pytest.raises(ContractError):
                validate_active_transitions(
                    Path("."),
                    "origin/main",
                )