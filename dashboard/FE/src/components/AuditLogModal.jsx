import React from 'react';
import { X, Lock } from 'lucide-react';

export default function AuditLogModal({ logs, onClose }) {
  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center p-4 bg-figma-scrim">
      <div className="bg-figma-canvas border border-figma-hairline rounded-lg shadow-elev-3 w-full max-w-3xl max-h-[85vh] flex flex-col overflow-hidden text-figma-ink font-sans text-body-sm">

        {/* Modal Header */}
        <div className="px-5 py-3.5 border-b border-figma-hairline bg-figma-surfaceSoft flex items-center justify-between">
          <div className="flex items-center space-x-2">
            <Lock className="w-4 h-4 text-figma-success" />
            <h2 className="text-body-sm font-bold text-figma-ink uppercase tracking-wider font-mono">
              Security Audit Trail ({logs.length} events logged)
            </h2>
          </div>
          <button
            onClick={onClose}
            className="w-9 h-9 flex items-center justify-center rounded-full bg-figma-canvas hover:bg-figma-hairlineSoft text-figma-ink border border-figma-hairline transition-colors"
          >
            <X className="w-4 h-4" />
          </button>
        </div>

        {/* Modal Body Table */}
        <div className="p-4 overflow-y-auto flex-1 font-mono text-body-sm">
          {logs.length === 0 ? (
            <div className="text-center py-12 font-sans opacity-50">
              No security audit events recorded in the current session.
            </div>
          ) : (
            <table className="w-full text-left border-collapse">
              <thead className="bg-figma-surfaceSoft text-figma-ink uppercase tracking-wider border-b border-figma-hairline text-caption">
                <tr>
                  <th className="py-2.5 px-3">Timestamp</th>
                  <th className="py-2.5 px-3">Analyst Role</th>
                  <th className="py-2.5 px-3">Event Type</th>
                  <th className="py-2.5 px-3">Target Case ID</th>
                  <th className="py-2.5 px-3">Audit Details</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-figma-hairlineSoft text-body-sm">
                {logs.map((log, i) => (
                  <tr key={i} className="hover:bg-figma-surfaceSoft">
                    <td className="py-2.5 px-3 whitespace-nowrap opacity-70">
                      {new Date(log.timestamp).toLocaleTimeString()}
                    </td>
                    <td className="py-2.5 px-3 text-figma-success font-bold whitespace-nowrap">
                      Senior Analyst (L2)
                    </td>
                    <td className="py-2.5 px-3 font-bold whitespace-nowrap">
                      <span className={`px-2 py-0.5 rounded-pill text-caption ${
                        log.eventType === 'PII_UNMASK_ACCESS'
                          ? 'bg-figma-blockCream text-figma-ink'
                          : 'bg-figma-blockLilac text-figma-ink'
                      }`}>
                        {log.eventType}
                      </span>
                    </td>
                    <td className="py-2.5 px-3 font-bold text-figma-ink whitespace-nowrap">
                      {log.caseId || 'N/A'}
                    </td>
                    <td className="py-2.5 px-3 text-figma-ink font-sans">
                      {log.details}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>

        {/* Modal Footer */}
        <div className="px-5 py-3 border-t border-figma-hairline bg-figma-surfaceSoft flex justify-between items-center text-body-sm font-sans">
          <span className="opacity-70">Immutable Session Audit Log &bull; PCI-DSS & SOC-2 Compliant</span>
          <button
            onClick={onClose}
            className="px-4 py-1.5 rounded-pill bg-figma-primary hover:opacity-80 text-figma-onPrimary font-medium"
          >
            Close Audit View
          </button>
        </div>

      </div>
    </div>
  );
}
