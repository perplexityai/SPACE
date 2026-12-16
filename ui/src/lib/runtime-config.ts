export type SpaceUiVariant = 'new' | 'legacy';

export interface SpaceUiRuntimeConfig {
  datadogDashboardUrl: string | null;
  datadogLogsUrl: string | null;
  legacyUiAvailable: boolean;
  uiVariant: SpaceUiVariant;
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
    legacyUiAvailable: cfg?.legacyUiAvailable === true,
    uiVariant: cfg?.uiVariant === 'legacy' ? 'legacy' : 'new',
  };
}
