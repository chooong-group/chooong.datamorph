//! Inspect only the ONNX protobuf fields that can carry external tensor data.
//! Field numbers are from the upstream ONNX onnx.proto ModelProto and graph schema.

use prost::Message;

use crate::MlError;

#[derive(Message)]
struct Model {
    #[prost(message, optional, tag = "7")]
    graph: Option<Graph>,
    #[prost(bytes, repeated, tag = "20")]
    training_info: Vec<Vec<u8>>,
    #[prost(message, repeated, tag = "25")]
    functions: Vec<Function>,
}

#[derive(Message)]
struct Graph {
    #[prost(message, repeated, tag = "1")]
    nodes: Vec<Node>,
    #[prost(message, repeated, tag = "5")]
    initializers: Vec<Tensor>,
    #[prost(message, repeated, tag = "15")]
    sparse: Vec<SparseTensor>,
}

#[derive(Message)]
struct Function {
    #[prost(message, repeated, tag = "7")]
    nodes: Vec<Node>,
    #[prost(message, repeated, tag = "11")]
    defaults: Vec<Attribute>,
}

#[derive(Message)]
struct Node {
    #[prost(message, repeated, tag = "5")]
    attributes: Vec<Attribute>,
}

#[derive(Message)]
struct Attribute {
    #[prost(message, optional, tag = "5")]
    tensor: Option<Tensor>,
    #[prost(message, optional, tag = "6")]
    graph: Option<Graph>,
    #[prost(message, repeated, tag = "10")]
    tensors: Vec<Tensor>,
    #[prost(message, repeated, tag = "11")]
    graphs: Vec<Graph>,
    #[prost(message, optional, tag = "22")]
    sparse_tensor: Option<SparseTensor>,
    #[prost(message, repeated, tag = "23")]
    sparse_tensors: Vec<SparseTensor>,
}

#[derive(Message)]
struct Tensor {
    #[prost(bytes, repeated, tag = "13")]
    external: Vec<Vec<u8>>,
    #[prost(int32, tag = "14")]
    location: i32,
}

#[derive(Message)]
struct SparseTensor {
    #[prost(message, optional, tag = "1")]
    values: Option<Tensor>,
    #[prost(message, optional, tag = "2")]
    indices: Option<Tensor>,
}

impl Tensor {
    fn embedded(&self) -> bool {
        self.location == 0 && self.external.is_empty()
    }
}

impl SparseTensor {
    fn embedded(&self) -> bool {
        self.values
            .iter()
            .chain(&self.indices)
            .all(Tensor::embedded)
    }
}

impl Graph {
    fn embedded(&self) -> bool {
        self.initializers.iter().all(Tensor::embedded)
            && self.sparse.iter().all(SparseTensor::embedded)
            && self.nodes.iter().all(Node::embedded)
    }
}

impl Node {
    fn embedded(&self) -> bool {
        self.attributes.iter().all(Attribute::embedded)
    }
}

impl Attribute {
    fn embedded(&self) -> bool {
        self.tensor
            .iter()
            .chain(&self.tensors)
            .all(Tensor::embedded)
            && self
                .sparse_tensor
                .iter()
                .chain(&self.sparse_tensors)
                .all(SparseTensor::embedded)
            && self.graph.iter().chain(&self.graphs).all(Graph::embedded)
    }
}

pub(super) fn validate(bytes: &[u8]) -> Result<(), MlError> {
    let model = Model::decode(bytes).map_err(|_| MlError::InvalidModel)?;
    if !model.training_info.is_empty()
        || !model.graph.is_some_and(|graph| graph.embedded())
        || !model.functions.iter().all(|function| {
            function.nodes.iter().all(Node::embedded)
                && function.defaults.iter().all(Attribute::embedded)
        })
    {
        return Err(MlError::InvalidModel);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_external_data_even_in_an_attribute_subgraph() {
        let model = Model {
            graph: Some(Graph {
                nodes: vec![Node {
                    attributes: vec![Attribute {
                        graph: Some(Graph {
                            sparse: vec![SparseTensor {
                                values: Some(Tensor {
                                    location: 1,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }],
                }],
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(validate(&model.encode_to_vec()), Err(MlError::InvalidModel));
    }
}
