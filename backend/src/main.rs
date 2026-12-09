#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // stdout 用于 CPR RPC v7 帧通信，禁止向 stdout 输出任何内容
    cpr_codex_aeon::serve(tokio::io::stdin(), tokio::io::stdout()).await
}
