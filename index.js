require('dotenv').config();
const { ZBClient } = require('zeebe-node');

const zbc = new ZBClient({
  camundaCloud: {
    clientId: process.env.ZEEBE_CLIENT_ID,
    clientSecret: process.env.ZEEBE_CLIENT_SECRET,
    clusterId: process.env.ZEEBE_ADDRESS.split('.')[0], // extract id before first dot
    clusterRegion: process.env.ZEEBE_CAMUNDA_CLOUD_REGION,
  }
});

const nowIso = () => new Date().toISOString();
// ===== Submission Flow Workers (simple & explicit) =====

const iso = () => new Date().toISOString();
const get = (v, path, dflt) => path.split('.').reduce((a,k)=> (a && a[k]!==undefined)? a[k] : dflt, v);

const getForce = (job) => job.variables?.forceOutcome || 'AUTO';

zbc.createWorker({
  taskType: 'validate-documents',
  taskHandler: async (job, _complete) => {
    const docs = job.variables?.documents || [];
    // simulate missing doc if none or force flag
    const missing = (getForce(job) === 'REQUIRE_AMENDMENT' || docs.length === 0)
      ? ['salary_certificate.pdf']
      : [];

    if (missing.length) {
      return job.complete({
        ...job.variables,
        validation: { valid: false, missing },
        status: 'AMENDMENT_REQUIRED'
      });
    }
    return job.complete({
      ...job.variables,
      validation: { valid: true },
      status: 'VALIDATED'
    });
  },
  onReady: () => console.log('🧩 worker ready: validate-documents'),
});

zbc.createWorker({
  taskType: 'submit-to-mule',
  taskHandler: async (job, _complete) => {
    if (getForce(job) === 'FAIL_SUBMIT') {
      // Throw a BPMN Error to route to your error boundary
      return job.error('SUBMIT_FAILED', 'Simulated submission failure');
    }
    return job.complete({
      ...job.variables,
      submission: { submissionId: 'SUB-' + Math.floor(Math.random()*100000), status: 'SUBMITTED' },
      status: 'SUBMITTED'
    });
  },
  onReady: () => console.log('🚚 worker ready: submit-to-mule'),
});

zbc.createWorker({
  taskType: 'final-approval',
  taskHandler: async (job, _complete) => {
    const forced = getForce(job);
    if (forced === 'FAIL_APPROVAL') {
      return job.complete({ ...job.variables, decision: { decision: 'REJECTED', reason: 'Simulated policy rule' }, status: 'REJECTED' });
    }
    // simple pseudo-score
    const score = Math.floor(Math.random()*100);
    const decision = score > 30 ? 'APPROVED' : 'REJECTED';
    return job.complete({
      ...job.variables,
      decision: { decision, score },
      status: decision
    });
  },
  onReady: () => console.log('✅ worker ready: final-approval'),
});

zbc.createWorker({
  taskType: 'update-appstore',
  taskHandler: async (job, _complete) => {
    // pretend we updated DF AppStore
    return job.complete({
      ...job.variables,
      appstoreUpdate: { updated: true, ts: nowIso() }
    });
  },
  onReady: () => console.log('🗂️ worker ready: update-appstore'),
});

zbc.createWorker({
  taskType: 'sofia',
  taskHandler: async (job, _complete) => {
    // pretend we updated DF AppStore
    return job.complete({
      ...job.variables,
      appstoreUpdate: { updated: true, ts: nowIso() }
    });
  },
  onReady: () => console.log('🗂️ worker ready: sofia'),
});



/**
 * Helper: update AppStore status (mock)
 * Expects: job.variables.statusNext (string)
 * Writes:  status, lastUpdate
 */
zbc.createWorker({
  taskType: 'appstore-update-status',
  workerId: 'appstore-update-status',
  taskHandler: async (job) => {
    const v = job.variables || {};
    const statusNext = v.statusNext || v.status || 'RECEIVED';

    const lastUpdate = {
      applicationId: v.applicationId || null,
      from: v.status || null,
      to: statusNext,
      at: iso()
    };

    return job.complete({
      ...v,
      status: statusNext,
      lastUpdate
    });
  },
  onReady: () => console.log('✅ worker ready: appstore-update-status'),
});

/**
 * First submission to Mule (sync – mocked)
 * Inputs:
 *  - variables.force.submit: "OK" | "FAIL" (default "OK")
 * On success: sets statusNext = "SUBMITTED" (BPMN continues)
 * On failure: throws BPMN Error with code "SUBMIT_FAILED"
 */
zbc.createWorker({
  taskType: 'submit-sync-to-mule',
  workerId: 'submit-sync-to-mule',
  taskHandler: async (job) => {
    const v = job.variables || {};
    const outcome = get(v, 'force.submit', 'OK');

    if (outcome === 'FAIL') {
      // caught by an Error Boundary Event with Error Code = SUBMIT_FAILED
      return job.error('SUBMIT_FAILED', 'Simulated submit failure');
    }

    const submission = {
      submissionId: 'SUB-' + Math.floor(Math.random()*100000),
      ts: iso(),
      status: 'SUBMITTED'
    };

    return job.complete({
      ...v,
      submission,
      statusNext: 'SUBMITTED'
    });
  },
  onReady: () => console.log('✅ worker ready: submit-sync-to-mule'),
});

/**
 * Re-submission after amendment (sync – mocked)
 * Inputs:
 *  - variables.force.resubmit: "OK" | "FAIL" (default "OK")
 * On success: sets statusNext = "AMENDMENT_SUBMITTED"
 * On failure: throws BPMN Error with code "AMENDMENT_FAILED"
 */
zbc.createWorker({
  taskType: 'resubmit-sync-to-mule',
  workerId: 'resubmit-sync-to-mule',
  taskHandler: async (job) => {
    const v = job.variables || {};
    const outcome = get(v, 'force.resubmit', 'OK');

    if (outcome === 'FAIL') {
      // caught by an Error Boundary Event with Error Code = AMENDMENT_FAILED
      return job.error('AMENDMENT_FAILED', 'Simulated re-submit failure');
    }

    const reSubmission = {
      submissionId: 'RESUB-' + Math.floor(Math.random()*100000),
      ts: iso(),
      status: 'AMENDMENT_SUBMITTED'
    };

    return job.complete({
      ...v,
      reSubmission,
      statusNext: 'AMENDMENT_SUBMITTED'
    });
  },
  onReady: () => console.log('✅ worker ready: resubmit-sync-to-mule'),
});



process.on('SIGINT', async () => { await zbc.close(); process.exit(0); });
