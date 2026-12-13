export interface SpaceUiRuntimeConfig {
  datadogDashboardUrl: string | null;
  datadogLogsUrl: string | null;
}

declare global {
  interface Window {
    __SPACE_UI_CONFIG__?: Partial<SpaceUiRuntimeConfig>;
  }
}

export function getRuntimeConfig(): SpaceUiRuntimeConfig {
  const cfg = typeof window !== 'undefined' ? window.__SPACE_UI_CONFIG__ : undefined;
  return {
    datadogDashboardUrl: typeof cfg?.datadogDashboardUrl === 'string' ? cfg.datadogDashboardUrl : null,
    datadogLogsUrl: typeof cfg?.datadogLogsUrl === 'string' ? cfg.datadogLogsUrl : null,
  };
}
