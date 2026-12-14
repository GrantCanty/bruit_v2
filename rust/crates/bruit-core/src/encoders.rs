//! Zero-allocation, L1-cache-resident streaming CPU inference kernels for
//! compact causal sequence encoders (`StreamingGru16` and `StreamingTcn16`).
//!
//! Both kernels match the PyTorch `StreamingGRU16` and `StreamingTCN16`
//! architectures used in the `multiscale-v3` 29-feature causal pipeline:
//! - Input standardization: `((raw_x - mean) / std).clamp(-10.0, 10.0)`
//! - Output rescaling: `head_out * out_scale`
//! - Fixed compile-time dimensions (`IN_DIM = 29`, `HIDDEN_DIM = 16`,
//!   `OUT_DIM = 3`) so weights and state live inline on the stack / struct
//!   with transposed weight matrices for unit-stride SIMD FMA vectorization.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Number of `multiscale-v3` input features per tick.
pub const IN_DIM: usize = 29;
/// Hidden / channel width of the compact streaming encoders.
pub const HIDDEN_DIM: usize = 16;
/// Number of multi-horizon regression outputs (`100ms`, `1s`, `5s`).
pub const OUT_DIM: usize = 3;
/// Number of GRU gate rows (`3 * HIDDEN_DIM`: reset, update, new).
pub const GRU_GATES: usize = 3 * HIDDEN_DIM;
/// Receptive field of the 5-layer `k=2, d=[1,2,4,8,16]` causal dilated TCN.
pub const TCN_RECEPTIVE_FIELD: usize = 32;

/// Validation / deserialization errors for streaming encoder weights.
#[derive(Debug, Error)]
pub enum EncoderError {
    #[error("failed to parse encoder weights JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid {field} shape: expected {expected}, got {actual}")]
    Shape {
        field: &'static str,
        expected: &'static str,
        actual: usize,
    },
    #[error("non-finite weight or scale value in {field}")]
    NonFinite { field: &'static str },
    #[error("non-positive input standard deviation in {field}")]
    NonPositiveStd { field: &'static str },
}

/// JSON-serializable input standardization and output scale parameters.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScalerWeights {
    pub in_mean: Vec<f32>,
    pub in_std: Vec<f32>,
    pub out_scale: Vec<f32>,
}

/// JSON-serializable weights for `StreamingGru16` matching PyTorch `nn.GRU`
/// row-major parameter shapes (`weight_ih_l0: [48, 29]`,
/// `weight_hh_l0: [48, 16]`, `bias_ih_l0: [48]`, `bias_hh_l0: [48]`,
/// `head_weight: [3, 16]`, `head_bias: [3]`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Gru16Weights {
    pub scaler: ScalerWeights,
    pub weight_ih: Vec<Vec<f32>>,
    pub weight_hh: Vec<Vec<f32>>,
    pub bias_ih: Vec<f32>,
    pub bias_hh: Vec<f32>,
    pub head_weight: Vec<Vec<f32>>,
    pub head_bias: Vec<f32>,
}

/// JSON-serializable weights for one `kernel_size=2` causal dilated TCN layer.
///
/// `weight_past[out_c][in_c]` corresponds to PyTorch `conv.weight[:, :, 0]`
/// (applied to `t - dilation`), and `weight_curr[out_c][in_c]` corresponds to
/// `conv.weight[:, :, 1]` (applied to `t`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TcnLayerWeights {
    pub dilation: usize,
    pub weight_past: Vec<Vec<f32>>,
    pub weight_curr: Vec<Vec<f32>>,
    pub bias: Vec<f32>,
}

/// JSON-serializable weights for `StreamingTcn16` (5 layers, `d = [1,2,4,8,16]`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tcn16Weights {
    pub scaler: ScalerWeights,
    pub layers: Vec<TcnLayerWeights>,
    pub head_weight: Vec<Vec<f32>>,
    pub head_bias: Vec<f32>,
}

#[derive(Debug, Clone)]
struct CompiledScaler {
    in_mean: [f32; IN_DIM],
    in_inv_std: [f32; IN_DIM],
    out_scale: [f32; OUT_DIM],
}

impl CompiledScaler {
    fn from_weights(w: &ScalerWeights) -> Result<Self, EncoderError> {
        let in_mean = copy_vec_1d::<IN_DIM>(&w.in_mean, "scaler.in_mean", "29")?;
        let in_std = copy_vec_1d::<IN_DIM>(&w.in_std, "scaler.in_std", "29")?;
        let out_scale = copy_vec_1d::<OUT_DIM>(&w.out_scale, "scaler.out_scale", "3")?;
        let mut in_inv_std = [0.0f32; IN_DIM];
        for i in 0..IN_DIM {
            if in_std[i] <= 0.0 {
                return Err(EncoderError::NonPositiveStd {
                    field: "scaler.in_std",
                });
            }
            in_inv_std[i] = 1.0 / in_std[i];
        }
        Ok(Self {
            in_mean,
            in_inv_std,
            out_scale,
        })
    }

    #[inline(always)]
    fn standardize(&self, raw_x: &[f32; IN_DIM]) -> [f32; IN_DIM] {
        let mut x = [0.0f32; IN_DIM];
        for i in 0..IN_DIM {
            x[i] = ((raw_x[i] - self.in_mean[i]) * self.in_inv_std[i]).clamp(-10.0, 10.0);
        }
        x
    }
}

/// Stateful, zero-allocation streaming 1-layer GRU (`D=29, H=16, O=3`,
/// 2,208 MACs/tick, ~8.8 KB weights + 64 B state).
#[derive(Debug, Clone)]
pub struct StreamingGru16 {
    scaler: CompiledScaler,
    /// Transposed `weight_ih`: `[IN_DIM][GRU_GATES]` for contiguous SIMD FMAs.
    w_ih_t: [[f32; GRU_GATES]; IN_DIM],
    /// Transposed `weight_hh`: `[HIDDEN_DIM][GRU_GATES]` for contiguous SIMD FMAs.
    w_hh_t: [[f32; GRU_GATES]; HIDDEN_DIM],
    bias_ih: [f32; GRU_GATES],
    bias_hh: [f32; GRU_GATES],
    head_w: [[f32; HIDDEN_DIM]; OUT_DIM],
    head_b: [f32; OUT_DIM],
    hidden: [f32; HIDDEN_DIM],
    steps: u64,
}

impl StreamingGru16 {
    /// Construct a `StreamingGru16` from validated weight tensors.
    pub fn from_weights(w: &Gru16Weights) -> Result<Self, EncoderError> {
        let scaler = CompiledScaler::from_weights(&w.scaler)?;
        let bias_ih = copy_vec_1d::<GRU_GATES>(&w.bias_ih, "bias_ih", "48")?;
        let bias_hh = copy_vec_1d::<GRU_GATES>(&w.bias_hh, "bias_hh", "48")?;
        let head_b = copy_vec_1d::<OUT_DIM>(&w.head_bias, "head_bias", "3")?;
        let head_w = copy_mat_2d::<OUT_DIM, HIDDEN_DIM>(&w.head_weight, "head_weight", "3x16")?;
        let w_ih_t = transpose_mat_2d::<GRU_GATES, IN_DIM>(&w.weight_ih, "weight_ih", "48x29")?;
        let w_hh_t = transpose_mat_2d::<GRU_GATES, HIDDEN_DIM>(&w.weight_hh, "weight_hh", "48x16")?;

        Ok(Self {
            scaler,
            w_ih_t,
            w_hh_t,
            bias_ih,
            bias_hh,
            head_w,
            head_b,
            hidden: [0.0; HIDDEN_DIM],
            steps: 0,
        })
    }

    /// Deserialize weights from JSON (exported from PyTorch).
    pub fn from_json(json_str: &str) -> Result<Self, EncoderError> {
        let weights: Gru16Weights = serde_json::from_str(json_str)?;
        Self::from_weights(&weights)
    }

    /// Reset hidden state (must be called on stream discontinuity / reconnect).
    #[inline]
    pub fn reset(&mut self) {
        self.hidden = [0.0; HIDDEN_DIM];
        self.steps = 0;
    }

    /// Number of consecutive ticks processed since the last `reset()`.
    #[inline]
    pub fn steps(&self) -> u64 {
        self.steps
    }

    /// Current hidden state vector.
    #[inline]
    pub fn hidden_state(&self) -> &[f32; HIDDEN_DIM] {
        &self.hidden
    }

    /// Advance the GRU by one tick using raw (unstandardized) `multiscale-v3`
    /// features and return the rescaled 3-horizon log-return forecasts.
    #[inline]
    pub fn step(&mut self, raw_x: &[f32; IN_DIM]) -> [f32; OUT_DIM] {
        let x = self.scaler.standardize(raw_x);
        self.step_standardized(&x)
    }

    /// Advance the GRU by one tick using already-standardized inputs.
    #[inline]
    pub fn step_standardized(&mut self, x: &[f32; IN_DIM]) -> [f32; OUT_DIM] {
        let mut gi = self.bias_ih;
        for (xi, row) in x.iter().zip(self.w_ih_t.iter()) {
            let v = *xi;
            for (acc, w) in gi.iter_mut().zip(row.iter()) {
                *acc = v.mul_add(*w, *acc);
            }
        }

        let mut gh = self.bias_hh;
        for (hj, row) in self.hidden.iter().zip(self.w_hh_t.iter()) {
            let v = *hj;
            for (acc, w) in gh.iter_mut().zip(row.iter()) {
                *acc = v.mul_add(*w, *acc);
            }
        }

        let mut next_h = [0.0f32; HIDDEN_DIM];
        for j in 0..HIDDEN_DIM {
            let r = sigmoid(gi[j] + gh[j]);
            let z = sigmoid(gi[HIDDEN_DIM + j] + gh[HIDDEN_DIM + j]);
            let n = (gi[2 * HIDDEN_DIM + j] + r * gh[2 * HIDDEN_DIM + j]).tanh();
            next_h[j] = (1.0 - z).mul_add(n, z * self.hidden[j]);
        }
        self.hidden = next_h;
        self.steps += 1;

        apply_head(
            &self.head_w,
            &self.head_b,
            &self.scaler.out_scale,
            &self.hidden,
        )
    }
}

/// Stateful, zero-allocation ring-buffered 5-layer causal dilated TCN
/// (`D=29, C=16, k=2, d=[1,2,4,8,16], O=3`, ReLU + residual on layers 1..4,
/// 3,024 MACs/tick, ~12.5 KB weights + ~2.0 KB ring buffers).
///
/// Because `1 + 2 + 4 + 8 + 16 = 31`, after 32 consecutive ticks (`steps() >= 32`)
/// every dilated path lands inside the active window and `step()` matches
/// PyTorch `StreamingTCN16.forward(x[t-31..=t])` to float32 precision.
#[derive(Debug, Clone)]
pub struct StreamingTcn16 {
    scaler: CompiledScaler,
    // Layer 0: IN_DIM -> HIDDEN_DIM, d = 1, no residual
    l0_w_past_t: [[f32; HIDDEN_DIM]; IN_DIM],
    l0_w_curr_t: [[f32; HIDDEN_DIM]; IN_DIM],
    l0_b: [f32; HIDDEN_DIM],
    // Layers 1..4: HIDDEN_DIM -> HIDDEN_DIM, d = [2, 4, 8, 16], residual
    w_past_t: [[[f32; HIDDEN_DIM]; HIDDEN_DIM]; 4],
    w_curr_t: [[[f32; HIDDEN_DIM]; HIDDEN_DIM]; 4],
    biases: [[f32; HIDDEN_DIM]; 4],
    head_w: [[f32; HIDDEN_DIM]; OUT_DIM],
    head_b: [f32; OUT_DIM],
    // Power-of-two ring buffers (bitmasked indexing, zero heap allocation)
    buf0: [f32; IN_DIM],
    buf1: [[f32; HIDDEN_DIM]; 2],
    buf2: [[f32; HIDDEN_DIM]; 4],
    buf3: [[f32; HIDDEN_DIM]; 8],
    buf4: [[f32; HIDDEN_DIM]; 16],
    pos1: usize,
    pos2: usize,
    pos3: usize,
    pos4: usize,
    steps: u64,
}

impl StreamingTcn16 {
    /// Construct a `StreamingTcn16` from validated weight tensors.
    pub fn from_weights(w: &Tcn16Weights) -> Result<Self, EncoderError> {
        const EXPECTED_DILATIONS: [usize; 5] = [1, 2, 4, 8, 16];
        let scaler = CompiledScaler::from_weights(&w.scaler)?;
        if w.layers.len() != 5 {
            return Err(EncoderError::Shape {
                field: "layers",
                expected: "5",
                actual: w.layers.len(),
            });
        }
        for (i, &exp_d) in EXPECTED_DILATIONS.iter().enumerate() {
            if w.layers[i].dilation != exp_d {
                return Err(EncoderError::Shape {
                    field: "layers[i].dilation",
                    expected: "[1, 2, 4, 8, 16]",
                    actual: w.layers[i].dilation,
                });
            }
        }

        let l0 = &w.layers[0];
        let l0_w_past_t = transpose_mat_2d::<HIDDEN_DIM, IN_DIM>(
            &l0.weight_past,
            "layers[0].weight_past",
            "16x29",
        )?;
        let l0_w_curr_t = transpose_mat_2d::<HIDDEN_DIM, IN_DIM>(
            &l0.weight_curr,
            "layers[0].weight_curr",
            "16x29",
        )?;
        let l0_b = copy_vec_1d::<HIDDEN_DIM>(&l0.bias, "layers[0].bias", "16")?;

        let mut w_past_t = [[[0.0f32; HIDDEN_DIM]; HIDDEN_DIM]; 4];
        let mut w_curr_t = [[[0.0f32; HIDDEN_DIM]; HIDDEN_DIM]; 4];
        let mut biases = [[0.0f32; HIDDEN_DIM]; 4];
        for idx in 0..4 {
            let layer = &w.layers[idx + 1];
            w_past_t[idx] = transpose_mat_2d::<HIDDEN_DIM, HIDDEN_DIM>(
                &layer.weight_past,
                "layers[1..5].weight_past",
                "16x16",
            )?;
            w_curr_t[idx] = transpose_mat_2d::<HIDDEN_DIM, HIDDEN_DIM>(
                &layer.weight_curr,
                "layers[1..5].weight_curr",
                "16x16",
            )?;
            biases[idx] = copy_vec_1d::<HIDDEN_DIM>(&layer.bias, "layers[1..5].bias", "16")?;
        }

        let head_w = copy_mat_2d::<OUT_DIM, HIDDEN_DIM>(&w.head_weight, "head_weight", "3x16")?;
        let head_b = copy_vec_1d::<OUT_DIM>(&w.head_bias, "head_bias", "3")?;

        Ok(Self {
            scaler,
            l0_w_past_t,
            l0_w_curr_t,
            l0_b,
            w_past_t,
            w_curr_t,
            biases,
            head_w,
            head_b,
            buf0: [0.0; IN_DIM],
            buf1: [[0.0; HIDDEN_DIM]; 2],
            buf2: [[0.0; HIDDEN_DIM]; 4],
            buf3: [[0.0; HIDDEN_DIM]; 8],
            buf4: [[0.0; HIDDEN_DIM]; 16],
            pos1: 0,
            pos2: 0,
            pos3: 0,
            pos4: 0,
            steps: 0,
        })
    }

    /// Deserialize weights from JSON (exported from PyTorch).
    pub fn from_json(json_str: &str) -> Result<Self, EncoderError> {
        let weights: Tcn16Weights = serde_json::from_str(json_str)?;
        Self::from_weights(&weights)
    }

    /// Zero all ring buffers (must be called on stream discontinuity / reconnect).
    #[inline]
    pub fn reset(&mut self) {
        self.buf0 = [0.0; IN_DIM];
        self.buf1 = [[0.0; HIDDEN_DIM]; 2];
        self.buf2 = [[0.0; HIDDEN_DIM]; 4];
        self.buf3 = [[0.0; HIDDEN_DIM]; 8];
        self.buf4 = [[0.0; HIDDEN_DIM]; 16];
        self.pos1 = 0;
        self.pos2 = 0;
        self.pos3 = 0;
        self.pos4 = 0;
        self.steps = 0;
    }

    /// Number of consecutive ticks processed since the last `reset()`.
    #[inline]
    pub fn steps(&self) -> u64 {
        self.steps
    }

    /// True once at least `TCN_RECEPTIVE_FIELD` (32) consecutive ticks have been
    /// processed since the last `reset()`.
    #[inline]
    pub fn is_warm(&self) -> bool {
        self.steps >= TCN_RECEPTIVE_FIELD as u64
    }

    /// Advance the TCN by one tick using raw (unstandardized) `multiscale-v3`
    /// features and return the rescaled 3-horizon log-return forecasts.
    #[inline]
    pub fn step(&mut self, raw_x: &[f32; IN_DIM]) -> [f32; OUT_DIM] {
        let x = self.scaler.standardize(raw_x);
        self.step_standardized(&x)
    }

    /// Advance the TCN by one tick using already-standardized inputs.
    #[inline]
    pub fn step_standardized(&mut self, x: &[f32; IN_DIM]) -> [f32; OUT_DIM] {
        // Layer 0 (d=1, IN_DIM -> HIDDEN_DIM, ReLU, no residual)
        let mut h = self.l0_b;
        for i in 0..IN_DIM {
            let xp = self.buf0[i];
            let xc = x[i];
            let wp = &self.l0_w_past_t[i];
            let wc = &self.l0_w_curr_t[i];
            for o in 0..HIDDEN_DIM {
                h[o] = xp.mul_add(wp[o], xc.mul_add(wc[o], h[o]));
            }
        }
        for v in &mut h {
            if *v < 0.0 {
                *v = 0.0;
            }
        }
        self.buf0 = *x;

        // Layer 1 (d=2, residual)
        let d1 = self.buf1[self.pos1];
        self.buf1[self.pos1] = h;
        self.pos1 = (self.pos1 + 1) & 1;
        h = residual_conv_step(
            &d1,
            &h,
            &self.w_past_t[0],
            &self.w_curr_t[0],
            &self.biases[0],
        );

        // Layer 2 (d=4, residual)
        let d2 = self.buf2[self.pos2];
        self.buf2[self.pos2] = h;
        self.pos2 = (self.pos2 + 1) & 3;
        h = residual_conv_step(
            &d2,
            &h,
            &self.w_past_t[1],
            &self.w_curr_t[1],
            &self.biases[1],
        );

        // Layer 3 (d=8, residual)
        let d3 = self.buf3[self.pos3];
        self.buf3[self.pos3] = h;
        self.pos3 = (self.pos3 + 1) & 7;
        h = residual_conv_step(
            &d3,
            &h,
            &self.w_past_t[2],
            &self.w_curr_t[2],
            &self.biases[2],
        );

        // Layer 4 (d=16, residual)
        let d4 = self.buf4[self.pos4];
        self.buf4[self.pos4] = h;
        self.pos4 = (self.pos4 + 1) & 15;
        h = residual_conv_step(
            &d4,
            &h,
            &self.w_past_t[3],
            &self.w_curr_t[3],
            &self.biases[3],
        );

        self.steps += 1;
        apply_head(&self.head_w, &self.head_b, &self.scaler.out_scale, &h)
    }
}

#[inline(always)]
fn residual_conv_step(
    past: &[f32; HIDDEN_DIM],
    curr: &[f32; HIDDEN_DIM],
    w_past_t: &[[f32; HIDDEN_DIM]; HIDDEN_DIM],
    w_curr_t: &[[f32; HIDDEN_DIM]; HIDDEN_DIM],
    bias: &[f32; HIDDEN_DIM],
) -> [f32; HIDDEN_DIM] {
    let mut acc = *bias;
    for i in 0..HIDDEN_DIM {
        let xp = past[i];
        let xc = curr[i];
        let wp = &w_past_t[i];
        let wc = &w_curr_t[i];
        for o in 0..HIDDEN_DIM {
            acc[o] = xp.mul_add(wp[o], xc.mul_add(wc[o], acc[o]));
        }
    }
    let mut out = [0.0f32; HIDDEN_DIM];
    for o in 0..HIDDEN_DIM {
        let act = if acc[o] > 0.0 { acc[o] } else { 0.0 };
        out[o] = curr[o] + act;
    }
    out
}

#[inline(always)]
fn apply_head(
    head_w: &[[f32; HIDDEN_DIM]; OUT_DIM],
    head_b: &[f32; OUT_DIM],
    out_scale: &[f32; OUT_DIM],
    h: &[f32; HIDDEN_DIM],
) -> [f32; OUT_DIM] {
    let mut y = [0.0f32; OUT_DIM];
    for o in 0..OUT_DIM {
        let mut acc = head_b[o];
        for j in 0..HIDDEN_DIM {
            acc = h[j].mul_add(head_w[o][j], acc);
        }
        y[o] = acc * out_scale[o];
    }
    y
}

#[inline(always)]
fn sigmoid(x: f32) -> f32 {
    1.0 / (1.0 + (-x).exp())
}

fn copy_vec_1d<const N: usize>(
    src: &[f32],
    field: &'static str,
    expected: &'static str,
) -> Result<[f32; N], EncoderError> {
    if src.len() != N {
        return Err(EncoderError::Shape {
            field,
            expected,
            actual: src.len(),
        });
    }
    let mut dst = [0.0f32; N];
    for (i, &v) in src.iter().enumerate() {
        if !v.is_finite() {
            return Err(EncoderError::NonFinite { field });
        }
        dst[i] = v;
    }
    Ok(dst)
}

fn copy_mat_2d<const R: usize, const C: usize>(
    src: &[Vec<f32>],
    field: &'static str,
    expected: &'static str,
) -> Result<[[f32; C]; R], EncoderError> {
    if src.len() != R {
        return Err(EncoderError::Shape {
            field,
            expected,
            actual: src.len(),
        });
    }
    let mut dst = [[0.0f32; C]; R];
    for (r, row) in src.iter().enumerate() {
        if row.len() != C {
            return Err(EncoderError::Shape {
                field,
                expected,
                actual: row.len(),
            });
        }
        for (c, &v) in row.iter().enumerate() {
            if !v.is_finite() {
                return Err(EncoderError::NonFinite { field });
            }
            dst[r][c] = v;
        }
    }
    Ok(dst)
}

fn transpose_mat_2d<const R: usize, const C: usize>(
    src: &[Vec<f32>],
    field: &'static str,
    expected: &'static str,
) -> Result<[[f32; R]; C], EncoderError> {
    if src.len() != R {
        return Err(EncoderError::Shape {
            field,
            expected,
            actual: src.len(),
        });
    }
    let mut dst = [[0.0f32; R]; C];
    for (r, row) in src.iter().enumerate() {
        if row.len() != C {
            return Err(EncoderError::Shape {
                field,
                expected,
                actual: row.len(),
            });
        }
        for (c, &v) in row.iter().enumerate() {
            if !v.is_finite() {
                return Err(EncoderError::NonFinite { field });
            }
            dst[c][r] = v;
        }
    }
    Ok(dst)
}

/// Deterministic pseudo-random weight generator for unit tests and benchmarks.
pub fn synthetic_gru16_weights(seed: u64) -> Gru16Weights {
    let mut rng = SplitMix64(seed);
    let scaler = ScalerWeights {
        in_mean: (0..IN_DIM).map(|_| rng.next_f32() * 0.1).collect(),
        in_std: (0..IN_DIM).map(|_| 0.5 + rng.next_f32().abs()).collect(),
        out_scale: vec![1e-4, 3e-4, 6e-4],
    };
    Gru16Weights {
        scaler,
        weight_ih: (0..GRU_GATES)
            .map(|_| (0..IN_DIM).map(|_| rng.next_f32() * 0.2).collect())
            .collect(),
        weight_hh: (0..GRU_GATES)
            .map(|_| (0..HIDDEN_DIM).map(|_| rng.next_f32() * 0.2).collect())
            .collect(),
        bias_ih: (0..GRU_GATES).map(|_| rng.next_f32() * 0.05).collect(),
        bias_hh: (0..GRU_GATES).map(|_| rng.next_f32() * 0.05).collect(),
        head_weight: (0..OUT_DIM)
            .map(|_| (0..HIDDEN_DIM).map(|_| rng.next_f32() * 0.2).collect())
            .collect(),
        head_bias: (0..OUT_DIM).map(|_| rng.next_f32() * 0.01).collect(),
    }
}

/// Deterministic pseudo-random weight generator for unit tests and benchmarks.
pub fn synthetic_tcn16_weights(seed: u64) -> Tcn16Weights {
    let mut rng = SplitMix64(seed);
    let scaler = ScalerWeights {
        in_mean: (0..IN_DIM).map(|_| rng.next_f32() * 0.1).collect(),
        in_std: (0..IN_DIM).map(|_| 0.5 + rng.next_f32().abs()).collect(),
        out_scale: vec![1e-4, 3e-4, 6e-4],
    };
    let dilations = [1usize, 2, 4, 8, 16];
    let layers = dilations
        .iter()
        .enumerate()
        .map(|(i, &d)| {
            let in_c = if i == 0 { IN_DIM } else { HIDDEN_DIM };
            TcnLayerWeights {
                dilation: d,
                weight_past: (0..HIDDEN_DIM)
                    .map(|_| (0..in_c).map(|_| rng.next_f32() * 0.15).collect())
                    .collect(),
                weight_curr: (0..HIDDEN_DIM)
                    .map(|_| (0..in_c).map(|_| rng.next_f32() * 0.15).collect())
                    .collect(),
                bias: (0..HIDDEN_DIM).map(|_| rng.next_f32() * 0.05).collect(),
            }
        })
        .collect();
    Tcn16Weights {
        scaler,
        layers,
        head_weight: (0..OUT_DIM)
            .map(|_| (0..HIDDEN_DIM).map(|_| rng.next_f32() * 0.2).collect())
            .collect(),
        head_bias: (0..OUT_DIM).map(|_| rng.next_f32() * 0.01).collect(),
    }
}

struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }

    fn next_f32(&mut self) -> f32 {
        // Uniform in [-1.0, 1.0]
        let u = (self.next_u64() >> 40) as f32 / ((1u32 << 24) as f32);
        2.0 * u - 1.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_seq(len: usize, seed: u64) -> Vec<[f32; IN_DIM]> {
        let mut rng = SplitMix64(seed);
        (0..len)
            .map(|_| {
                let mut row = [0.0f32; IN_DIM];
                for v in &mut row {
                    *v = rng.next_f32() * 2.0;
                }
                row
            })
            .collect()
    }

    #[test]
    fn tcn_continuous_stream_matches_exact_32_tick_window() {
        let weights = synthetic_tcn16_weights(42);
        let json = serde_json::to_string(&weights).unwrap();
        let mut stream = StreamingTcn16::from_json(&json).unwrap();
        let mut windowed = StreamingTcn16::from_weights(&weights).unwrap();

        let seq = make_seq(80, 99);
        for t in 0..seq.len() {
            let y_stream = stream.step(&seq[t]);
            assert!(y_stream.iter().all(|v| v.is_finite()));
            if t >= TCN_RECEPTIVE_FIELD - 1 {
                assert!(stream.is_warm());
                windowed.reset();
                let mut y_win = [0.0f32; OUT_DIM];
                for row in &seq[t + 1 - TCN_RECEPTIVE_FIELD..=t] {
                    y_win = windowed.step(row);
                }
                for o in 0..OUT_DIM {
                    let diff = (y_stream[o] - y_win[o]).abs();
                    assert!(
                        diff < 1e-6,
                        "tick {t} out {o}: stream={} win={} diff={diff}",
                        y_stream[o],
                        y_win[o]
                    );
                }
            }
        }
    }

    #[test]
    fn gru_reset_and_json_roundtrip_are_exact() {
        let weights = synthetic_gru16_weights(7);
        let json = serde_json::to_string(&weights).unwrap();
        let mut g1 = StreamingGru16::from_json(&json).unwrap();
        let mut g2 = StreamingGru16::from_weights(&weights).unwrap();

        let seq = make_seq(40, 123);
        let mut out1 = Vec::new();
        for row in &seq {
            out1.push(g1.step(row));
        }
        g1.reset();
        assert_eq!(g1.steps(), 0);
        for (row, expected) in seq.iter().zip(out1.iter()) {
            let y1 = g1.step(row);
            let y2 = g2.step(row);
            assert_eq!(y1, *expected);
            assert_eq!(y2, *expected);
        }
    }

    #[test]
    fn rejects_bad_shapes_and_non_finite_weights() {
        let mut w = synthetic_gru16_weights(1);
        w.scaler.in_std[0] = 0.0;
        assert!(matches!(
            StreamingGru16::from_weights(&w),
            Err(EncoderError::NonPositiveStd { .. })
        ));

        let mut tw = synthetic_tcn16_weights(1);
        tw.layers[2].dilation = 99;
        assert!(matches!(
            StreamingTcn16::from_weights(&tw),
            Err(EncoderError::Shape { .. })
        ));

        let mut tw2 = synthetic_tcn16_weights(1);
        tw2.head_bias[0] = f32::NAN;
        assert!(matches!(
            StreamingTcn16::from_weights(&tw2),
            Err(EncoderError::NonFinite { .. })
        ));
    }
}
