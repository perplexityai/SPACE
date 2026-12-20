import { IconAlertTriangle } from '@tabler/icons-react';
import { Tooltip } from 'antd';
import { StatusPill, type SemanticTone } from '@/components/ui-primitives';
import { networkPolicyTagText } from '@/lib/network-policy';

interface NetworkPolicyGenerationTagProps {
  desired: number | null | undefined;
  applied: number | null | undefined;
  policyLabel?: string | null;
  desiredSource?: string | null;
  observedSource?: string | null;
}

function sourceLabel(source: string | null | undefined) {
  switch (source) {
    case 'template':
      return 'template';
    case 'override':
      return 'override';
    default:
      return source || 'policy';
  }
}

function generationLabel(
  source: string | null | undefined,
  generation: number | null | undefined,
) {
  if (generation === null || generation === undefined || generation === 0) {
    return 'not observed';
  }
  const prefix = source ? `${sourceLabel(source)}-` : '';
  return `${prefix}gen${generation}`;
}

export default function NetworkPolicyGenerationTag({
  desired,
  applied,
  policyLabel,
  desiredSource,
  observedSource,
}: NetworkPolicyGenerationTagProps) {
  if (!desired) return null;
  const text = networkPolicyTagText(policyLabel, desired, applied);
  const label = text.label;
  const sourceMatches = !desiredSource || !observedSource || desiredSource === observedSource;
  const tooltipTitle = () => {
    const current = generationLabel(observedSource ?? desiredSource, applied);
    const summary = `${text.meaning}\n${text.sync}`;
    if (applied === desired && sourceMatches) {
      return <span style={{ whiteSpace: 'pre-line' }}>{`${summary}\ncurrent: ${current}`}</span>;
    }
    return (
      <span style={{ whiteSpace: 'pre-line' }}>
        {`${summary}\ndesired: ${generationLabel(desiredSource, desired)}\ncurrent: ${current}`}
      </span>
    );
  };

  let tone: SemanticTone = 'neutral';
  let showAlert = false;
  if (applied === null || applied === undefined) {
    tone = 'neutral';
  } else if (applied === 0 || !sourceMatches) {
    tone = 'warning';
  } else if (applied < desired) {
    const urgent = desired - applied > 2;
    tone = urgent ? 'negative' : 'warning';
    showAlert = urgent;
  } else if (applied > desired) {
    tone = 'warning';
    showAlert = true;
  }

  return (
    <Tooltip title={tooltipTitle()}>
      <span style={{ display: 'inline-flex' }}>
        <StatusPill
          tone={tone}
          icon={showAlert ? <IconAlertTriangle size={12} stroke={1.75} /> : undefined}
        >
          {label}
        </StatusPill>
      </span>
    </Tooltip>
  );
}
