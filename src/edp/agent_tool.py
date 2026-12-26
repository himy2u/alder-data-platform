"""Turn the API's OpenAPI document into agent tool definitions, and run a tool call against the API.

No model is involved here. A model only chooses a tool name and arguments. This file checks and runs them.
"""


def _plain(schema):
    """Drop the null branch FastAPI adds for optional parameters, and the title."""
    if "anyOf" in schema:
        branches = [b for b in schema["anyOf"] if b.get("type") != "null"]
        schema = {**{k: v for k, v in schema.items() if k != "anyOf"}, **branches[0]}
    return {k: v for k, v in schema.items() if k not in ("title", "default")}


def tool_definitions(openapi):
    tools = []
    for ops in openapi["paths"].values():
        for op in ops.values():
            params = op.get("parameters", [])
            tools.append({
                "name": op["operationId"],
                "description": op["description"].strip(),
                "input_schema": {
                    "type": "object",
                    "properties": {p["name"]: {**_plain(p["schema"]), "description": p.get("description", "")} for p in params},
                    "required": [p["name"] for p in params if p.get("required")],
                },
            })
    return tools


def call_tool(client, openapi, name, arguments):
    """Run one tool call. Unknown tools and unknown arguments are refused before anything is sent."""
    for path, ops in openapi["paths"].items():
        for op in ops.values():
            if op["operationId"] != name:
                continue
            allowed = {p["name"] for p in op.get("parameters", [])}
            extra = set(arguments) - allowed
            if extra:
                raise ValueError(f"{name} does not accept: {sorted(extra)}")
            response = client.get(path, params=arguments)
            return {"status_code": response.status_code, "body": response.json()}
    raise ValueError(f"unknown tool: {name}")
