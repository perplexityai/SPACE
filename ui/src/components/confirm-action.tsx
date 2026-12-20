import { cloneElement, useState, type MouseEvent, type ReactElement, type ReactNode } from 'react';
import { Modal, type ButtonProps } from 'antd';

type ConfirmActionProps = {
  children: ReactElement<Pick<ButtonProps, 'onClick' | 'disabled' | 'loading' | 'aria-haspopup'>>;
  title: ReactNode;
  description?: ReactNode;
  okText: ReactNode;
  cancelText?: ReactNode;
  okType?: ButtonProps['type'] | 'danger';
  okButtonProps?: ButtonProps;
  disabled?: boolean;
  onConfirm: () => void | Promise<unknown>;
  onCancel?: () => void;
};

// Keep the dialog with its row so that removing a target or changing scope
// also invalidates the pending action. Don't mount a portal for every row.
export function ConfirmAction({
  children, title, description, okText, cancelText = 'Cancel', okType, okButtonProps,
  disabled, onConfirm, onCancel,
}: ConfirmActionProps) {
  const [phase, setPhase] = useState<'idle' | 'open' | 'pending' | 'closing'>('idle');
  const unavailable = Boolean(disabled || children.props.disabled || children.props.loading);
  const pending = phase === 'pending';
  const trigger = cloneElement(children, {
    'aria-haspopup': 'dialog',
    disabled: unavailable,
    onClick: (event: MouseEvent<HTMLElement>) => {
      children.props.onClick?.(event);
      if (!event.defaultPrevented && !unavailable) setPhase('open');
    },
  });

  if (phase === 'idle') return trigger;

  const confirm = async () => {
    if (phase !== 'open' || unavailable) return;
    setPhase('pending');
    try {
      await onConfirm();
    } finally {
      setPhase('closing');
    }
  };

  return (
    <>
      {trigger}
      <Modal
        className="space-confirm-action"
        open={phase !== 'closing'}
        title={title}
        okText={okText}
        cancelText={cancelText}
        okButtonProps={{
          danger: okType === 'danger',
          ...okButtonProps,
          disabled: unavailable || okButtonProps?.disabled,
        }}
        cancelButtonProps={{ autoFocus: true, disabled: pending }}
        confirmLoading={pending}
        closable={!pending}
        mask={{ closable: false }}
        keyboard={!pending}
        onOk={confirm}
        onCancel={() => {
          if (pending) return;
          onCancel?.();
          setPhase('closing');
        }}
        afterClose={() => setPhase('idle')}
      >
        {description}
      </Modal>
    </>
  );
}
