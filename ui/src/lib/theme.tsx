import { createContext, useContext, useEffect, useMemo, useState, ReactNode } from 'react';
import { ConfigProvider } from 'antd';
import { createCuriosityTheme } from './curiosity-theme';

export type ThemeMode = 'light' | 'dark' | 'auto';

interface ThemeContextType {
  mode: ThemeMode;
  setMode: (mode: ThemeMode) => void;
  isDark: boolean;
}

const ThemeContext = createContext<ThemeContextType>({
  mode: 'auto',
  setMode: () => {},
  isDark: true,
});

function getSystemDark() {
  if (typeof window === 'undefined') return true;
  return window.matchMedia('(prefers-color-scheme: dark)').matches;
}

function getInitialMode(): ThemeMode {
  if (typeof window === 'undefined') return 'auto';
  const stored = localStorage.getItem('theme-mode') as ThemeMode | null;
  if (stored && ['light', 'dark', 'auto'].includes(stored)) {
    return stored;
  }
  return 'auto';
}

export function ThemeProvider({ children }: { children: ReactNode }) {
  const [mode, setModeState] = useState<ThemeMode>(getInitialMode);
  const [systemDark, setSystemDark] = useState(getSystemDark);

  useEffect(() => {
    const mq = window.matchMedia('(prefers-color-scheme: dark)');
    const handler = (e: MediaQueryListEvent) => setSystemDark(e.matches);
    mq.addEventListener('change', handler);
    return () => mq.removeEventListener('change', handler);
  }, []);

  const setMode = (m: ThemeMode) => {
    setModeState(m);
    localStorage.setItem('theme-mode', m);
  };

  const isDark = mode === 'dark' || (mode === 'auto' && systemDark);
  const appearance = useMemo(() => createCuriosityTheme({ isDark }), [isDark]);

  useEffect(() => {
    const scheme = isDark ? 'dark' : 'light';
    document.documentElement.setAttribute('data-color-scheme', scheme);
    document.documentElement.style.colorScheme = scheme;
  }, [isDark]);

  return (
    <ThemeContext.Provider value={{ mode, setMode, isDark }}>
      <ConfigProvider theme={appearance.config} button={{ className: appearance.buttonClassName }}>
        {children}
      </ConfigProvider>
    </ThemeContext.Provider>
  );
}

export function useTheme() {
  return useContext(ThemeContext);
}

export function useCuriosityTheme(primaryColor?: string | null) {
  const { isDark } = useTheme();
  return useMemo(() => createCuriosityTheme({ isDark, primaryColor }), [isDark, primaryColor]);
}
