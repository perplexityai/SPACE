import { Redirect, Route, Switch } from 'wouter';
import { AuthProvider } from '@/lib/auth';
import { ThemeProvider } from '@/lib/theme';
import LoginPage from '@/app/login/page';
import DashboardLayout from '@/app/dashboard/layout';
import DashboardPage from '@/app/dashboard/page';
import OrgsPage from '@/app/dashboard/orgs/page';
import OrgDetailPage from '@/app/dashboard/orgs/[id]/page';
import UsersPage from '@/app/dashboard/users/page';
import UserDetailPage from '@/app/dashboard/users/[id]/page';
import ApiKeysPage from '@/app/dashboard/api-keys/page';
import SandboxesPage from '@/app/dashboard/sandboxes/page';
import SandboxDetailRoute from '@/app/dashboard/sandboxes/[id]/page';
import CredentialRulesPage from '@/app/dashboard/credential-rules/page';
import TemplatesPageRoute from '@/app/dashboard/templates/page';
import TemplateDetailRoute from '@/app/dashboard/templates/[name]/page';
import NodesPage from '@/app/dashboard/nodes/page';
import NodeDetailPage from '@/app/dashboard/nodes/[id]/page';
import OperationsPage from '@/app/dashboard/operations/page';
import AuditPage from '@/app/dashboard/audit/page';
import RateLimitsPage from '@/app/dashboard/rate-limits/page';
import AccessPage from '@/app/dashboard/access/page';

export default function App() {
  return (
    <ThemeProvider>
      <AuthProvider>
        <Switch>
          <Route path="/">
            <Redirect to="/login" replace />
          </Route>
          <Route path="/login" component={LoginPage} />
          <Route path="/dashboard/*?">
            <DashboardLayout>
              <Switch>
                <Route path="/dashboard" component={DashboardPage} />
                <Route path="/dashboard/orgs" component={OrgsPage} />
                <Route path="/dashboard/orgs/:id">{(params) => <OrgDetailPage key={params.id} />}</Route>
                <Route path="/dashboard/users">{() => <UsersPage />}</Route>
                <Route path="/dashboard/users/:id">{(params) => <UserDetailPage key={params.id} />}</Route>
                <Route path="/dashboard/api-keys">{() => <ApiKeysPage />}</Route>
                <Route path="/dashboard/sandboxes" component={SandboxesPage} />
                <Route path="/dashboard/sandboxes/:id">{(params) => <SandboxDetailRoute key={params.id} />}</Route>
                <Route path="/dashboard/credential-rules">{() => <CredentialRulesPage />}</Route>
                <Route path="/dashboard/templates" component={TemplatesPageRoute} />
                <Route path="/dashboard/templates/:name">{(params) => <TemplateDetailRoute key={params.name} />}</Route>
                <Route path="/dashboard/nodes" component={NodesPage} />
                <Route path="/dashboard/nodes/:id">{(params) => <NodeDetailPage key={params.id} />}</Route>
                <Route path="/dashboard/operations" component={OperationsPage} />
                <Route path="/dashboard/audit" component={AuditPage} />
                <Route path="/dashboard/rate-limits" component={RateLimitsPage} />
                <Route path="/dashboard/access">{() => <AccessPage />}</Route>
                <Route>
                  <Redirect to="/dashboard" replace />
                </Route>
              </Switch>
            </DashboardLayout>
          </Route>
          <Route>
            <Redirect to="/login" replace />
          </Route>
        </Switch>
      </AuthProvider>
    </ThemeProvider>
  );
}
