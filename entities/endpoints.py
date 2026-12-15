from dataclasses import dataclass
from typing import Union

# Default row-count check used when publishing: a new load must have between DEFAULT_MIN_RATIO and
# DEFAULT_MAX_RATIO times the rows of the currently published load
DEFAULT_MIN_RATIO = 0.75
DEFAULT_MAX_RATIO = 1.50


@dataclass
class CustomField:
    field_name: str
    gcs_folder: str
    fields: set
    min_ratio: float = DEFAULT_MIN_RATIO
    max_ratio: float = DEFAULT_MAX_RATIO


@dataclass
class Endpoint:
    name: str
    gcs_folder: str
    fields: set
    has_university_id: bool
    has_grad_year: bool
    nested_fields: Union[None, list] = None
    custom_field: Union[None, CustomField] = None
    min_ratio: float = DEFAULT_MIN_RATIO
    max_ratio: float = DEFAULT_MAX_RATIO


def create_endpoint_object(config: dict) -> Endpoint:
    endpoint = Endpoint(
        name=config["name"],
        gcs_folder=config["gcs_folder"],
        fields=config["fields"],
        has_university_id=config["has_university_id"],
        has_grad_year=config["has_grad_year"],
        min_ratio=config.get("min_ratio", DEFAULT_MIN_RATIO),
        max_ratio=config.get("max_ratio", DEFAULT_MAX_RATIO),
    )
    endpoint.nested_fields = config.get("nested_fields")
    if config.get("custom_field"):
        custom_field = _create_custom_field_object(config["custom_field"])
        endpoint.custom_field = custom_field

    return endpoint


def _create_custom_field_object(field: dict) -> CustomField:
    return CustomField(**field)
