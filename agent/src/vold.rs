/*
 * Copyright (C) 2026 The Android Open Source Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use async_trait::async_trait;
use mockall::automock;
use sdv_status_rs::{derive, SdvResult, SdvStatus, SdvStatusCode};
use tokio::process::Command;

const VDC_COMMAND: &str = "/system/bin/vdc";

#[automock]
#[async_trait]
pub trait VoldService: Send + Sync {
    /// Start the file system checkpoint on the next boot. The "boot_attempts"
    /// parameter controls how many successive boots to leave the checkpoint enabled.
    /// If no more boot attempts remain, then the checkpoint is disabled and user data
    /// will be persisted once again.
    ///
    /// If this is called with a "boot_attempts" value of 0, then the checkpoint will
    /// be disabled on the next boot.
    async fn start_checkpoint(&self, boot_attempts: i32) -> SdvResult<()>;

    /// Commit the user data changes to permanent storage. If the filesystem is not in
    /// checkpoint mode, this does not have an effect.
    ///
    /// If the filesystem is in checkpoint mode, it will also mark the current boot slot as
    /// successful.
    async fn commit_changes(&self) -> SdvResult<()>;
}

pub struct VdcVoldService {
    vdc_path: String,
}

impl VdcVoldService {
    pub fn new() -> Self {
        VdcVoldService { vdc_path: VDC_COMMAND.to_string() }
    }

    #[cfg(test)]
    fn with_path(path: &str) -> Self {
        VdcVoldService { vdc_path: path.to_string() }
    }
}

// The VdcVoldService requires that the calling user is either root (UID 0) or system (UID 1000).
#[async_trait]
impl VoldService for VdcVoldService {
    async fn start_checkpoint(&self, boot_attempts: i32) -> SdvResult<()> {
        self.run_vdc_command(&["checkpoint", "startCheckpoint", &boot_attempts.to_string()]).await
    }

    async fn commit_changes(&self) -> SdvResult<()> {
        self.run_vdc_command(&["checkpoint", "commitChanges"]).await
    }
}

impl VdcVoldService {
    async fn run_vdc_command(&self, args: &[&str]) -> SdvResult<()> {
        let vdc_output =
            Command::new(&self.vdc_path).args(args).output().await.map_err(derive!(
                SdvStatusCode::Internal,
                format!("Failed to run {} with args {args:?} through vdc", self.vdc_path)
            ))?;

        if !vdc_output.status.success() {
            return Err(SdvStatus::with_message(
                SdvStatusCode::Internal,
                format!("{} failed with args {args:?}: {vdc_output:?}", self.vdc_path),
            ));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_start_checkpoint_fails_if_command_missing() {
        let service = VdcVoldService::with_path("/non/existent/vdc");
        let result = service.start_checkpoint(1).await;

        assert!(result.is_err());
        assert_eq!(result.unwrap_err().status_code(), SdvStatusCode::Internal);
    }

    #[tokio::test]
    async fn test_commit_changes_fails_if_command_missing() {
        let service = VdcVoldService::with_path("/non/existent/vdc");
        let result = service.commit_changes().await;

        assert!(result.is_err());
        assert_eq!(result.unwrap_err().status_code(), SdvStatusCode::Internal);
    }
}
