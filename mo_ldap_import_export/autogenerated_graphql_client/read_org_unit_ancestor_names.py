from datetime import datetime

from pydantic import Field

from .base_model import BaseModel


class ReadOrgUnitAncestorNames(BaseModel):
    org_units: "ReadOrgUnitAncestorNamesOrgUnits"


class ReadOrgUnitAncestorNamesOrgUnits(BaseModel):
    objects: list["ReadOrgUnitAncestorNamesOrgUnitsObjects"]


class ReadOrgUnitAncestorNamesOrgUnitsObjects(BaseModel):
    validities: list["ReadOrgUnitAncestorNamesOrgUnitsObjectsValidities"]


class ReadOrgUnitAncestorNamesOrgUnitsObjectsValidities(BaseModel):
    validity: "ReadOrgUnitAncestorNamesOrgUnitsObjectsValiditiesValidity"
    name: str
    ancestors: list["ReadOrgUnitAncestorNamesOrgUnitsObjectsValiditiesAncestors"]


class ReadOrgUnitAncestorNamesOrgUnitsObjectsValiditiesValidity(BaseModel):
    from_: datetime = Field(alias="from")
    to: datetime | None


class ReadOrgUnitAncestorNamesOrgUnitsObjectsValiditiesAncestors(BaseModel):
    name: str


ReadOrgUnitAncestorNames.update_forward_refs()
ReadOrgUnitAncestorNamesOrgUnits.update_forward_refs()
ReadOrgUnitAncestorNamesOrgUnitsObjects.update_forward_refs()
ReadOrgUnitAncestorNamesOrgUnitsObjectsValidities.update_forward_refs()
ReadOrgUnitAncestorNamesOrgUnitsObjectsValiditiesValidity.update_forward_refs()
ReadOrgUnitAncestorNamesOrgUnitsObjectsValiditiesAncestors.update_forward_refs()
