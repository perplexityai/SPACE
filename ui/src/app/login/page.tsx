import { useEffect, useState } from 'react';
import { useLocation } from 'wouter';
import { Alert, Button, Flex, Form, Input, Spin } from 'antd';
import { takeSignInNotice } from '@/lib/sign-in-notice';
import { useAuth } from '@/lib/auth';
import { ConsoleAccessProblem, SIGN_IN_AGAIN_PATH } from '@/lib/console-auth';
import { useTheme } from '@/lib/theme';
import { CONSOLE_BRAND } from '@/lib/brand-config';
import { DefaultSpaceSymbol, ThemeSwitcher } from '@/components/ui-primitives';

const ACCESS_PROBLEM_TEXT: Record<ConsoleAccessProblem, { message: string; description: string }> = {
  unauthenticated: {
    message: 'Your sign-in could not be verified',
    description: 'Sign in again to continue. If this keeps happening, contact your administrator.',
  },
  forbidden: {
    message: 'You are not authorized to use this console',
    description: 'Your account is signed in but has not been granted console access. Contact your administrator.',
  },
  unavailable: {
    message: 'Sign-in is temporarily unavailable',
    description: 'The console could not verify your sign-in right now. Try again in a moment.',
  },
  error: {
    message: 'Something went wrong while signing you in',
    description: 'Try again in a moment.',
  },
};

export default function LoginPage() {
  const [error, setError] = useState('');
  // Set by a flow that ended this browser's session, such as a password change.
  const [notice, setNotice] = useState<string | null>(null);
  // Taking the notice clears it, so under React Strict Mode the effect's
  // second run finds none; keep what the first run took.
  useEffect(() => {
    const taken = takeSignInNotice();
    if (taken) setNotice(taken);
  }, []);
  const [submitting, setSubmitting] = useState(false);
  const { user, loading, authMode, authModeError, accessProblem, login, logout, retry } = useAuth();
  const { mode, setMode, isDark } = useTheme();
  const [, setLocation] = useLocation();

  const external = authMode?.mode === 'external';
  const logoSrc = isDark ? CONSOLE_BRAND.logoDarkUrl : CONSOLE_BRAND.logoLightUrl;

  // Someone already signed in (either mode) has nothing to do here.
  useEffect(() => {
    if (!loading && user && !submitting) {
      setLocation('/dashboard', { replace: true });
    }
  }, [loading, user, submitting, setLocation]);

  const handleSubmit = async (values: { email: string; password: string }) => {
    setError('');
    setSubmitting(true);
    try {
      await login(values.email, values.password);
      setLocation('/dashboard');
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : 'Login failed');
    } finally {
      setSubmitting(false);
    }
  };

  let body: React.ReactNode;
  if (authModeError) {
    body = (
      <>
        <Alert
          type="error"
          showIcon
          title="Could not load sign-in settings"
          description="The console could not reach the SPACE API."
          style={{ marginBottom: 16 }}
        />
        <Button size="large" block onClick={retry}>
          Try again
        </Button>
      </>
    );
  } else if (!authMode || (external && (loading || user))) {
    body = (
      <Flex justify="center" style={{ paddingTop: 24, paddingBottom: 24 }} data-testid="login-checking">
        <Spin />
      </Flex>
    );
  } else if (external) {
    const problem = accessProblem ? ACCESS_PROBLEM_TEXT[accessProblem] : null;
    body = (
      <>
        <p
          style={{
            marginTop: 0,
            marginBottom: 18,
            fontSize: 'var(--type-body)',
            lineHeight: 1.5,
            color: 'var(--fg-secondary)',
            textAlign: 'center',
          }}
        >
          This console uses {authMode.providerName}. No SPACE password is needed.
        </p>
        {problem && (
          <Alert
            type={accessProblem === 'forbidden' ? 'warning' : 'error'}
            showIcon
            title={problem.message}
            description={problem.description}
            style={{ marginBottom: 16 }}
            data-testid={`access-problem-${accessProblem}`}
          />
        )}
        <Flex vertical gap={10}>
          {accessProblem === 'forbidden' ? null : (
            <Button
              type="primary"
              size="large"
              block
              onClick={() => {
                // A full navigation, so the proxy can run its sign-in flow.
                window.location.assign(SIGN_IN_AGAIN_PATH);
              }}
            >
              Continue with {authMode.providerName}
            </Button>
          )}
          <Button size="large" block onClick={() => logout()}>
            Sign out of {authMode.providerName}
          </Button>
        </Flex>
      </>
    );
  } else {
    body = (
      <>
        {notice && (
          <Alert
            title={notice}
            type="info"
            showIcon
            closable
            style={{ marginBottom: 16 }}
            onClose={() => setNotice(null)}
          />
        )}
        {error && (
          <Alert
            title={error}
            type="error"
            showIcon
            closable
            style={{ marginBottom: 16 }}
            onClose={() => setError('')}
          />
        )}
        <Form layout="vertical" onFinish={handleSubmit} autoComplete="off" requiredMark={false}>
          <Form.Item label="Email" name="email" rules={[{ required: true, message: 'Enter your email address' }]}>
            <Input size="large" placeholder="operator@company.com" autoComplete="username" />
          </Form.Item>
          <Form.Item label="Password" name="password" rules={[{ required: true, message: 'Enter your password' }]}>
            <Input.Password size="large" placeholder="Password" autoComplete="current-password" />
          </Form.Item>
          <Form.Item style={{ marginBottom: 0, marginTop: 8 }}>
            <Button type="primary" htmlType="submit" size="large" block loading={submitting}>
              Log in
            </Button>
          </Form.Item>
        </Form>
      </>
    );
  }

  return (
    <div
      style={{
        position: 'relative',
        minHeight: '100dvh',
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'center',
        paddingTop: 76,
        paddingBottom: 24,
        paddingLeft: 16,
        paddingRight: 16,
        backgroundColor: 'var(--bg-base)',
        color: 'var(--fg-primary)',
      }}
    >
      <div style={{ position: 'absolute', top: 14, right: 16 }}>
        <ThemeSwitcher mode={mode} onChange={setMode} />
      </div>

      <section
        className="space-panel"
        style={{
          width: 420,
          maxWidth: '100%',
          paddingTop: 32,
          paddingBottom: 32,
          paddingLeft: 28,
          paddingRight: 28,
        }}
      >
        <div
          style={{
            display: 'flex',
            flexDirection: 'column',
            alignItems: 'center',
            textAlign: 'center',
            marginBottom: 24,
          }}
        >
          {logoSrc ? (
            <img
              src={logoSrc}
              alt={CONSOLE_BRAND.logoAlt}
              width={28}
              height={29}
              style={{ display: 'block', marginBottom: 14 }}
            />
          ) : (
            <div style={{ marginBottom: 14 }}>
              <DefaultSpaceSymbol size={28} />
            </div>
          )}
          <h1
            style={{
              margin: 0,
              fontFamily: 'var(--font-sans)',
              fontSize: 'var(--type-page)',
              lineHeight: 1.25,
              fontWeight: 'var(--fw-semibold)',
              letterSpacing: '-0.02em',
              color: 'var(--fg-primary)',
            }}
          >
            SPACE Console
          </h1>
          <p
            style={{
              marginTop: 6,
              marginBottom: 0,
              fontSize: 'var(--type-body)',
              color: 'var(--fg-secondary)',
            }}
          >
            Control plane administration for cluster operators.
          </p>
        </div>

        {body}
      </section>
    </div>
  );
}
