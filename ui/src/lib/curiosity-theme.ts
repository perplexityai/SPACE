import { theme } from 'antd';
import type { ThemeConfig } from 'antd';
import { CONSOLE_BRAND } from './brand-config.ts';

type Tokens = NonNullable<ThemeConfig['token']>;

// Semantic product UI palette.
// Ant Design's legacy eighth tag slot is mapped to neutral slate.
const palettes = {
  light: {
    page: '#FBFBFB',
    surface: '#FFFFFF',
    sidebar: '#F4F5F5',
    text: '#0B2833',
    metadata: '#52666F',
    accent: '#016A71',
    accentHover: '#0C4F54',
    accentActive: '#0F3639',
    accentText: '#016A71',
    status: {
      Success: ['#016B1D', '#016B1D'],
      Warning: ['#97431A', '#97431A'],
      Error: ['#A23544', '#A23544'],
      Info: ['#006495', '#006495'],
    },
    tags: {
      blue: ['#006495', '#006495'],
      geekblue: ['#006495', '#006495'],
      purple: ['#3D5560', '#3D5560'],
      gold: ['#825503', '#825503'],
      green: ['#016B1D', '#016B1D'],
      orange: ['#97431A', '#97431A'],
      red: ['#A23544', '#A23544'],
      cyan: ['#016A71', '#016A71'],
    },
    fill: '#1C1C1C',
    mutedOpacity: 0.75,
    borderOpacity: 0.15,
    fillOpacity: 0.035,
  },
  dark: {
    page: '#15171B',
    surface: '#1B1D21',
    sidebar: '#101216',
    text: '#DBDEE3',
    metadata: '#969DA6',
    accent: '#4E99A3',
    accentHover: '#64A6AF',
    accentActive: '#3B828C',
    accentText: '#69B4BD',
    status: {
      Success: ['#73B572', '#539E55'],
      Warning: ['#E28A60', '#D57141'],
      Error: ['#F08C96', '#DC6973'],
      Info: ['#77AADC', '#5691C7'],
    },
    tags: {
      blue: ['#77AADC', '#5691C7'],
      geekblue: ['#77AADC', '#5691C7'],
      purple: ['#8E9DA6', '#7A8B95'],
      gold: ['#D1953A', '#C3882C'],
      green: ['#73B572', '#539E55'],
      orange: ['#E28A60', '#D57141'],
      red: ['#F08C96', '#DC6973'],
      cyan: ['#69B4BD', '#4E99A3'],
    },
    fill: '#DBDEE3',
    mutedOpacity: 0.68,
    borderOpacity: 0.12,
    fillOpacity: 0.035,
  },
} as const;

function channels(hex: string) {
  return [1, 3, 5].map((offset) => parseInt(hex.slice(offset, offset + 2), 16));
}

function translucent(hex: string, opacity: number) {
  return `rgba(${channels(hex).join(', ')}, ${opacity})`;
}

function composite(background: string, foreground: string, opacity: number) {
  const base = channels(background);
  return `#${channels(foreground).map((value, index) =>
    Math.round(value * opacity + base[index] * (1 - opacity)).toString(16).padStart(2, '0'),
  ).join('')}`;
}

export interface CuriosityAppearance {
  config: ThemeConfig;
  buttonClassName: string;
  primaryColor: string;
  surfaces: { page: string; sidebar: string; sidebarBorder: string };
}

/** Resolve appearance without depending on an authenticated organization. */
export function createCuriosityTheme({
  isDark,
  primaryColor,
}: {
  isDark: boolean;
  primaryColor?: string | null;
}): CuriosityAppearance {
  const palette = palettes[isDark ? 'dark' : 'light'];
  const algorithm = isDark ? theme.darkAlgorithm : theme.defaultAlgorithm;
  const border = translucent(palette.text, palette.borderOpacity);
  const divider = translucent(palette.text, 0.07);
  const fill = translucent(palette.fill, palette.fillOpacity);
  const strongerFill = translucent(palette.fill, palette.fillOpacity * 2);
  const accentBackground = translucent(palette.accent, isDark ? 0.13 : 0.09);

  const token: Tokens = {
    fontFamily: CONSOLE_BRAND.fontSans,
    fontFamilyCode: CONSOLE_BRAND.fontMono,
    fontSize: 14,
    fontSizeSM: 12,
    fontSizeHeading3: 20,
    lineHeight: 20 / 14,
    fontWeightStrong: isDark ? 550 : 600,
    controlHeight: 36,
    controlHeightSM: 30,
    controlHeightLG: 40,
    borderRadius: 8,
    borderRadiusSM: 6,
    borderRadiusLG: 12,
    colorBgBase: palette.page,
    colorBgLayout: palette.page,
    colorBgContainer: palette.surface,
    colorBgElevated: palette.surface,
    colorText: palette.text,
    colorTextSecondary: translucent(palette.text, palette.mutedOpacity),
    colorTextTertiary: palette.metadata,
    colorTextDisabled: translucent(palette.text, 0.22),
    colorTextPlaceholder: palette.metadata,
    colorTextLightSolid: palette.page,
    colorBorder: border,
    colorBorderSecondary: divider,
    colorSplit: divider,
    colorFill: strongerFill,
    colorFillSecondary: strongerFill,
    colorFillTertiary: fill,
    colorFillQuaternary: fill,
    colorBgContainerDisabled: fill,
    colorBgTextHover: fill,
    colorBgTextActive: strongerFill,
    colorBgMask: isDark ? 'rgba(16, 18, 22, 0.72)' : 'rgba(212, 212, 212, 0.70)',
    colorPrimary: palette.accent,
    colorPrimaryHover: palette.accentHover,
    colorPrimaryActive: palette.accentActive,
    colorPrimaryBg: accentBackground,
    colorPrimaryBgHover: translucent(palette.accent, 0.065),
    colorPrimaryBorder: palette.accent,
    colorPrimaryBorderHover: palette.accentHover,
    colorPrimaryText: palette.accentText,
    colorPrimaryTextHover: palette.accentText,
    colorPrimaryTextActive: palette.accentText,
    // Keep generic links neutral so teal stays reserved for primary CTAs,
    // active/selected states, and keyboard focus rings.
    colorLink: palette.text,
    colorLinkHover: translucent(palette.text, 0.78),
    colorLinkActive: palette.text,
    controlOutline: translucent(palette.accent, 0.22),
    boxShadow: 'none',
    boxShadowSecondary: isDark
      ? '0 6px 14px rgba(0, 0, 0, 0.45)'
      : '0 4px 12px rgba(11, 40, 51, 0.12)',
  };

  // Accent customization keeps its complete derived state family together.
  const override = primaryColor?.trim();
  if (override) {
    const derived = theme.getDesignToken({
      algorithm,
      token: { colorPrimary: override, colorLink: override },
    });
    const accentKeys = [
      'colorPrimary', 'colorPrimaryHover', 'colorPrimaryActive', 'colorPrimaryBg',
      'colorPrimaryBgHover', 'colorPrimaryBorder', 'colorPrimaryBorderHover',
      'colorPrimaryText', 'colorPrimaryTextHover', 'colorPrimaryTextActive',
      'colorLink', 'colorLinkHover', 'colorLinkActive', 'controlOutline', 'colorTextLightSolid',
    ] as const;
    for (const key of accentKeys) token[key] = derived[key];
  }

  for (const [name, [color, tint]] of Object.entries(palette.status)) {
    const status = name as keyof typeof palette.status;
    token[`color${status}`] = color;
    token[`color${status}Text`] = color;
    token[`color${status}Bg`] = translucent(tint, isDark ? 0.13 : 0.09);
    token[`color${status}Border`] = translucent(tint, 0.26);
  }

  // Numbered Tag palettes are independent of semantic success/error tokens.
  for (const name of Object.keys(palette.tags) as (keyof typeof palette.tags)[]) {
    const [color, tint] = palette.tags[name];
    token[name] = color;
    token[`${name}1`] = translucent(tint, isDark ? 0.13 : 0.09);
    token[`${name}2`] = token[`${name}1`];
    token[`${name}3`] = translucent(tint, 0.24);
    token[`${name}6`] = color;
    token[`${name}7`] = color;
    for (const shade of [1, 2, 3, 6, 7] as const) {
      token[`${name}-${shade}`] = token[`${name}${shade}`];
    }
  }

  const primary = token.colorPrimary!;
  const selectedBackground = token.colorPrimaryBg!;
  return {
    primaryColor: primary,
    buttonClassName: isDark && !override ? 'curiosity-dark-primary' : '',
    surfaces: { page: palette.page, sidebar: palette.sidebar, sidebarBorder: border },
    config: {
      algorithm: (seed) => ({ ...algorithm(seed), ...token }),
      token,
      components: {
        Table: {
          headerBg: composite(palette.surface, palette.fill, palette.fillOpacity),
          rowHoverBg: composite(palette.surface, palette.fill, palette.fillOpacity),
          headerColor: token.colorTextSecondary,
          borderColor: divider,
          headerSplitColor: 'transparent',
          cellPaddingBlockSM: 8,
          cellPaddingInlineSM: 12,
        },
        Menu: {
          itemBg: 'transparent',
          itemSelectedBg: selectedBackground,
          itemSelectedColor: token.colorPrimaryText,
          itemHoverBg: fill,
          itemBorderRadius: 8,
          itemHeight: 38,
        },
        Button: {
          primaryShadow: 'none',
          defaultShadow: 'none',
          dangerShadow: 'none',
          defaultBg: palette.surface,
          defaultColor: palette.text,
          defaultBorderColor: border,
        },
        Input: { activeBorderColor: primary, hoverBorderColor: primary },
        Select: { optionSelectedBg: selectedBackground, optionActiveBg: fill },
        Card: { headerBg: 'transparent' },
        Tag: { defaultBg: fill, defaultColor: token.colorTextSecondary },
        Segmented: { trackBg: fill, itemSelectedBg: palette.surface },
        Modal: { contentBg: palette.surface, headerBg: palette.surface },
        Message: { contentBg: palette.surface },
      },
    },
  };
}

// The sandbox terminal stays dark in both modes.
const terminalPalette = palettes.dark;
const brighten = (hex: string) => composite(hex, '#ffffff', 0.25);
export const terminalColors = {
  background: terminalPalette.sidebar,
  foreground: terminalPalette.text,
  cursor: terminalPalette.accent,
  cursorAccent: terminalPalette.sidebar,
  selectionBackground: translucent(terminalPalette.accent, 0.35),
  black: terminalPalette.surface,
  red: terminalPalette.tags.red[0],
  green: terminalPalette.tags.green[0],
  yellow: terminalPalette.tags.gold[0],
  blue: terminalPalette.tags.blue[0],
  magenta: terminalPalette.tags.orange[0],
  cyan: terminalPalette.tags.cyan[0],
  white: terminalPalette.text,
  brightBlack: composite(terminalPalette.sidebar, terminalPalette.text, 0.5),
  brightRed: brighten(terminalPalette.tags.red[0]),
  brightGreen: brighten(terminalPalette.tags.green[0]),
  brightYellow: brighten(terminalPalette.tags.gold[0]),
  brightBlue: brighten(terminalPalette.tags.blue[0]),
  brightMagenta: brighten(terminalPalette.tags.orange[0]),
  brightCyan: brighten(terminalPalette.tags.cyan[0]),
  brightWhite: '#ffffff',
} as const;
