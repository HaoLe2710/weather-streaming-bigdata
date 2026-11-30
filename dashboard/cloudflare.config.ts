import { bindings, defineConfig, defineWorker } from "cf/config";

export default defineConfig({
  worker: defineWorker({
    name: "weather-streaming-dashboard",
    entrypoint: "vinext/server/fetch-handler",
    compatibilityDate: "2026-11-29",
    assets: {
      htmlHandling: "none",
      notFoundHandling: "none",
      runWorkerFirst: ["/*", "!/_next/static/*", "!/*/_next/static/*"],
    },
    env: {
      ASSETS: bindings.assets(),
      DASHBOARD_LIVE_WEATHER_SOURCE: bindings.text("r2"),
      DASHBOARD_LIVE_WEATHER_R2_BUCKET: bindings.text("weather-live-forecasts"),
      DASHBOARD_LIVE_WEATHER_R2_ENDPOINT: bindings.text("https://bae567c126b6d043659b4c28bd772269.r2.cloudflarestorage.com/"),
      DASHBOARD_LIVE_WEATHER_FRESHNESS_THRESHOLD_SECONDS: bindings.text("5400"),
      DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID: bindings.secret(),
      DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY: bindings.secret(),
    },
  }),
});
