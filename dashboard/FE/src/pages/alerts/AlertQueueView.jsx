import React, { useState } from 'react';
import TransactionStreamTable from './TransactionStreamTable';
import { ErrorBanner, Loading } from '../../components/ui';
import { useApi } from '../../api/client';

export default function AlertQueueView({ windowMinutes, refreshMs, onUpdated, reviews, onSelect }) {
  const [decision, setDecision] = useState('');
  const limit = 500;
  const { data, error } = useApi('/alerts', { minutes: windowMinutes, decision, limit }, refreshMs);
  React.useEffect(() => { if (data) onUpdated?.(); }, [data, onUpdated]);

  if (!data) return error ? <ErrorBanner error={error} /> : <Loading />;

  return (
    <div className="space-y-4">
      <ErrorBanner error={error} />
      <TransactionStreamTable
        alerts={data.alerts}
        capped={data.alerts.length >= limit}
        decision={decision}
        setDecision={setDecision}
        reviews={reviews}
        onSelectTransaction={onSelect}
        isLive={Boolean(refreshMs)}
      />
    </div>
  );
}
