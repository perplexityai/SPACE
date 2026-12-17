/**
 * Default OSS console brand configuration.
 *
 * Downstream distributions can override this module alongside
 * `src/styles/brand-override.css` to supply custom typefaces and brand marks
 * without embedding private assets in the open-source repository.
 */
export interface ConsoleBrandAssets {
  /** Optional dark-theme brand mark URL; falls back to the neutral SPACE monogram. */
  logoDarkUrl: string | null;
  /** Optional light-theme brand mark URL; falls back to the neutral SPACE monogram. */
  logoLightUrl: string | null;
  /** Accessible label for the brand mark when a custom logo URL is configured. */
  logoAlt: string;
  /** Primary UI sans-serif font stack. */
  fontSans: string;
  /** Monospace font stack for identifiers, hashes, logs, and terminal output. */
  fontMono: string;
}

export const CONSOLE_BRAND: ConsoleBrandAssets = {
  logoDarkUrl: null,
  logoLightUrl: null,
  logoAlt: 'SPACE',
  fontSans: 'ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif',
  fontMono: 'ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace',
};
