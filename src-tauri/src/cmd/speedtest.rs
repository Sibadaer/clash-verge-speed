use crate::cmd::{CmdResult, StringifyErr as _};
use crate::feat::{self, SpeedTestProgress, SpeedTestRequest};
use tauri::ipc::Channel;

#[tauri::command]
#[specta::specta]
pub async fn run_speed_test(request: SpeedTestRequest, on_event: Channel<SpeedTestProgress>) -> CmdResult {
    feat::run_speed_test(request, on_event).await.stringify_err()
}

#[tauri::command]
#[specta::specta]
pub fn cancel_speed_test() {
    feat::cancel_speed_test();
}
