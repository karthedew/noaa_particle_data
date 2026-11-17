from deployment.swagger import local_spec


def test_local_routes_and_auth_preserve_anonymous_token_access():
    original = {
        "openapi": "3.1.1", "servers": [{"url": "https://localhost"}],
        "security": [{"OAuth2": ["catalog"]}, {"BearerAuth": []}],
        "components": {"securitySchemes": {"OAuth2": {"type": "oauth2"}},
                       "schemas": {"Repository": {"type": "object"}}},
        "paths": {
            "/v1/oauth/tokens": {"post": {"security": [{}, {"BearerAuth": []}]}},
            "/public": {"get": {"security": []}},
            "/polaris/v1/noaa/namespaces/gps/icechunk-repositories": {"get": {}},
        },
    }
    local = local_spec(original, "/api/catalog")
    assert local["servers"][0]["url"] == "/api/catalog"
    assert local["security"] == [{"BearerAuth": []}]
    assert local["paths"]["/v1/oauth/tokens"]["post"]["security"] == [{}, {"BearerAuth": []}]
    assert local["paths"]["/public"]["get"]["security"] == []
    assert local["components"]["schemas"] == original["components"]["schemas"]
    assert original["servers"] == [{"url": "https://localhost"}]
    assert "OAuth2" in original["components"]["securitySchemes"]


def test_management_base_path_includes_version():
    local = local_spec({"paths": {"/catalogs": {"get": {}}}, "security": [{"OAuth2": []}]},
                      "/api/management/v1")
    assert local["servers"][0]["url"] + next(iter(local["paths"])) == "/api/management/v1/catalogs"
    assert local["security"] == [{"BearerAuth": []}]
