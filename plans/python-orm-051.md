# Python ORM 0.5.1

Developers can describe a table with a standard dataclass, insert its instances or existing dictionary rows, and build queries from the table's column names. A typed table accepts instances of its declared model. Server descriptors remain authoritative for row and query validation. Reads keep their existing dictionary result shape.

| Scenario | Acceptance |
| --- | --- |
| ORM51-1 | Create the orders schema from a dataclass, insert mixed rows, and compare the paid-orders grouped totals with the dictionary and free-function API. |
| ORM51-2 | Reject invalid schema annotations, invalid values, unknown columns and incompatible expressions. Prove batch validation precedes submission and the server independently validates wire inputs. |
| ORM51-3 | Bind predicates, select, group, sort and all five aggregates to table columns. A column count excludes nulls and terminal count still executes the query. |
| ORM51-4 | Check the packaged Python types and the equivalent TypeScript column API. Build both ORM packages at 0.5.1. |

Dataclasses are Python-specific. TypeScript uses its existing native schema and object row representation. Both clients use the existing server protocol.

Existing tables can opt into a model when reopened by name or ID. The SDK checks the model against the returned descriptor. Runtime column discovery works for dictionary schemas and models. Static inference for a dataclass's dynamic column names uses an optional mypy plugin.
