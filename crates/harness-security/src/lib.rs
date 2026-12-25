//! `harness-security` — credential storage, approval policies, and secret masking (§13).
//!
//! Three modules:
//!   * [`credentials`] — encrypted at-rest credential store with scope isolation
//!   * [`approval`] — policy engine for dangerous-tool gate-keeping
//!   * [`mask`] — uniform secret masking for display and logs

pub mod approval;
pub mod credentials;
pub mod mask;

pub use approval::{
    ApprovalDecision, ApprovalEngine, ApprovalOutcome, ApprovalRule, PendingApprovals, Verdict,
};
pub use credentials::{CredentialStore, EncryptedFileStore, SecretBytes};
pub use mask::{mask_bytes, secret_mask};
