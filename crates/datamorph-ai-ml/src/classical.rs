use std::collections::{BTreeMap, BTreeSet};

use crate::MlError;

fn check_input(sample: &[f32], width: usize) -> Result<(), MlError> {
    if sample.len() != width || sample.iter().any(|value| !value.is_finite()) {
        return Err(MlError::InvalidInput);
    }
    Ok(())
}

pub struct LinearClassifier {
    labels: Vec<String>,
    weights: Vec<Vec<f32>>,
    bias: Vec<f32>,
    width: usize,
}

impl LinearClassifier {
    /// A multiclass linear model with host-provisioned coefficients.
    pub fn new(
        labels: Vec<String>,
        weights: Vec<Vec<f32>>,
        bias: Vec<f32>,
    ) -> Result<Self, MlError> {
        let width = weights.first().map_or(0, Vec::len);
        if width == 0
            || labels.len() < 2
            || labels.len() != weights.len()
            || labels.len() != bias.len()
            || labels.iter().collect::<BTreeSet<_>>().len() != labels.len()
            || labels.iter().any(|label| label.trim().is_empty())
            || weights.iter().any(|row| check_input(row, width).is_err())
            || bias.iter().any(|value| !value.is_finite())
        {
            return Err(MlError::InvalidConfiguration);
        }
        Ok(Self {
            labels,
            weights,
            bias,
            width,
        })
    }

    pub fn predict(&self, sample: &[f32]) -> Result<&str, MlError> {
        check_input(sample, self.width)?;
        let classes = self.labels.iter().zip(&self.weights).zip(&self.bias);
        let mut best = ("", f64::NEG_INFINITY);
        for ((label, weights), &bias) in classes {
            let score = weights
                .iter()
                .zip(sample)
                .fold(f64::from(bias), |sum, (&weight, &value)| {
                    sum + f64::from(weight) * f64::from(value)
                });
            if score > best.1 || (score == best.1 && label.as_str() < best.0) {
                best = (label, score);
            }
        }
        Ok(best.0)
    }
}

pub struct NearestCentroid {
    classes: BTreeMap<String, Vec<f64>>,
    width: usize,
}

impl NearestCentroid {
    /// Fit one Euclidean centroid per class from equally wide, labelled feature vectors.
    pub fn fit(samples: &[(&str, &[f32])]) -> Result<Self, MlError> {
        let width = samples.first().map_or(0, |(_, sample)| sample.len());
        if width == 0 {
            return Err(MlError::InvalidInput);
        }
        let mut classes = BTreeMap::<String, (Vec<f64>, usize)>::new();
        for &(label, sample) in samples {
            check_input(sample, width)?;
            if label.trim().is_empty() {
                return Err(MlError::InvalidInput);
            }
            let (total, count) = classes
                .entry(label.to_owned())
                .or_insert_with(|| (vec![0.0; width], 0));
            for (sum, &value) in total.iter_mut().zip(sample) {
                *sum += f64::from(value);
            }
            *count += 1;
        }
        if classes.len() < 2 {
            return Err(MlError::InvalidInput);
        }
        let classes = classes
            .into_iter()
            .map(|(label, (mut total, count))| {
                for value in &mut total {
                    *value /= count as f64;
                }
                (label, total)
            })
            .collect();
        Ok(Self { classes, width })
    }

    pub fn predict(&self, sample: &[f32]) -> Result<&str, MlError> {
        check_input(sample, self.width)?;
        let mut best = ("", f64::INFINITY);
        for (label, center) in &self.classes {
            let distance = center
                .iter()
                .zip(sample)
                .map(|(&mean, &value)| (mean - f64::from(value)).powi(2))
                .sum::<f64>();
            if distance < best.1 {
                best = (label, distance);
            }
        }
        Ok(best.0)
    }
}

#[derive(Debug)]
pub struct Anomaly {
    pub anomalous: bool,
    /// Largest absolute z-score. Undefined for a deviation from a constant feature.
    pub score: Option<f64>,
}

/// Fit population means and deviations with Welford's online variance calculation.
pub struct ZScoreDetector {
    mean: Vec<f64>,
    deviations: Vec<f64>,
    cutoff: f64,
}

impl ZScoreDetector {
    pub fn fit(samples: &[&[f32]], cutoff: f64) -> Result<Self, MlError> {
        let width = samples.first().map_or(0, |sample| sample.len());
        if samples.len() < 2 || width == 0 || !cutoff.is_finite() || cutoff <= 0.0 {
            return Err(MlError::InvalidConfiguration);
        }
        let mut mean = vec![0.0; width];
        let mut deviations = vec![0.0; width];
        for (index, sample) in samples.iter().enumerate() {
            check_input(sample, width)?;
            for ((mean, squared), &value) in mean.iter_mut().zip(&mut deviations).zip(*sample) {
                let value = f64::from(value);
                let delta = value - *mean;
                *mean += delta / (index + 1) as f64;
                *squared += delta * (value - *mean);
            }
        }
        for deviation in &mut deviations {
            *deviation = (*deviation / samples.len() as f64).max(0.0).sqrt();
        }
        Ok(Self {
            mean,
            deviations,
            cutoff,
        })
    }

    pub fn inspect(&self, sample: &[f32]) -> Result<Anomaly, MlError> {
        check_input(sample, self.mean.len())?;
        let mut score: f64 = 0.0;
        for ((&mean, &deviation), &value) in self.mean.iter().zip(&self.deviations).zip(sample) {
            let delta = (f64::from(value) - mean).abs();
            if deviation == 0.0 {
                if delta != 0.0 {
                    return Ok(Anomaly {
                        anomalous: true,
                        score: None,
                    });
                }
            } else {
                score = score.max(delta / deviation);
            }
        }
        Ok(Anomaly {
            anomalous: score >= self.cutoff,
            score: Some(score),
        })
    }
}
