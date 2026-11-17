window.onload = function () {
  window.ui = SwaggerUIBundle({
    urls: [
      { url: "/specs/catalog.json", name: "Polaris catalog + Icechunk repositories" },
      { url: "/specs/management.json", name: "Polaris management" }
    ],
    "urls.primaryName": "Polaris catalog + Icechunk repositories",
    dom_id: "#swagger-ui",
    deepLinking: true,
    filter: true,
    docExpansion: "list",
    persistAuthorization: false,
    validatorUrl: null,
    presets: [SwaggerUIBundle.presets.apis, SwaggerUIStandalonePreset],
    plugins: [SwaggerUIBundle.plugins.DownloadUrl],
    layout: "StandaloneLayout"
  });
};
