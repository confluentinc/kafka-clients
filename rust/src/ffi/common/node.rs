// Copyright 2025 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `kafka_common_Node_t`: `org.apache.kafka.common.Node` (CLAUDE.md §4).
//!
//! The handle owns a [`Node`] plus the NUL-terminated copies of its `host`,
//! `idString()` and `rack` that the borrowed string getters hand out, built
//! once at construction. Every holder of nodes in the FFI (`PartitionInfo`,
//! `Cluster`, the admin descriptions) stores [`NodeInner`]s so the pointers
//! it hands out stay valid for its own lifetime.

use crate::ffi::precondition::{require_element, require_list, require_ref, require_str};
use std::ffi::{CString, c_char, c_void};
use std::ptr;
use std::sync::LazyLock;

use crate::common::Node;
use crate::ffi::ffi_guard;
use crate::ffi::util::{box_list, c_str_to_option, destroy_boxed, into_c_string, kafka_List_t, owned_c_string};

/// Opaque handle to a [`Node`] (broker).
#[repr(C)]
pub struct kafka_common_Node_t {
    _private: [u8; 0],
}

/// What a `kafka_common_Node_t` points at: the value plus the
/// NUL-terminated strings its getters borrow out.
pub(crate) struct NodeInner {
    node: Node,
    host_c: CString,
    id_string_c: CString,
    rack_c: Option<CString>,
}

impl NodeInner {
    pub(crate) fn new(node: Node) -> Self {
        let host_c = owned_c_string(node.host());
        let id_string_c = owned_c_string(node.id_string());
        let rack_c = node.rack().map(owned_c_string);
        Self { node, host_c, id_string_c, rack_c }
    }

    pub(crate) fn node(&self) -> &Node {
        &self.node
    }

    /// A borrowed handle on `self`, valid as long as `self`.
    pub(crate) fn as_ptr(&self) -> *const kafka_common_Node_t {
        self as *const Self as *const kafka_common_Node_t
    }
}

/// `Node.noNode()`: the one instance standing for "no node", never freed.
static NO_NODE: LazyLock<NodeInner> = LazyLock::new(|| NodeInner::new(Node::no_node().clone()));

/// Hands `node` to C as an owned handle, freed with
/// `kafka_common_Node_destroy`.
pub(crate) fn box_node(node: Node) -> *mut kafka_common_Node_t {
    Box::into_raw(Box::new(NodeInner::new(node))) as *mut kafka_common_Node_t
}

/// The node behind a handle.
///
/// # Safety
///
/// `node` must be a valid node handle, alive for `'a`.
pub(crate) unsafe fn node_ref<'a>(node: *const kafka_common_Node_t, param: &'static str) -> &'a Node {
    // SAFETY: Per this function's `# Safety`, `node` is a valid node handle alive for `'a`, so it
    // points at a live `NodeInner`: the `Box::into_raw` of `box_node`, the `static` `NO_NODE`,
    // which is never dropped, or one a holder (`PartitionInfo`, `Cluster`, `TopicPartitionInfo`,
    // the admin descriptions) stores and hands out through `NodeInner::as_ptr`, which lives as long
    // as that holder. No call mutates a `NodeInner`, so the shared reference is sound for `'a`.
    unsafe { require_ref::<_, NodeInner>(node, param) }.node()
}

/// A copy of the node behind a nullable handle: null is Java's `null`.
///
/// # Safety
///
/// `node` must be null or a valid node handle.
pub(crate) unsafe fn optional_node(node: *const kafka_common_Node_t) -> Option<Node> {
    if node.is_null() {
        None
    } else {
        // SAFETY: `node` is non-null (checked above) and, per this function's `# Safety`, a valid
        // node handle, as `node_ref` requires; the node is cloned, so the borrow lasts for this
        // call only.
        Some(unsafe { node_ref(node, "node") }.clone())
    }
}

/// A borrowed handle on an optional cached node, null for `None`.
pub(crate) fn optional_node_ptr(node: Option<&NodeInner>) -> *const kafka_common_Node_t {
    node.map_or(ptr::null(), NodeInner::as_ptr)
}

/// Hands copies of `nodes` to C as an owned list of `kafka_common_Node_t *`.
pub(crate) fn node_list(nodes: &[Node]) -> *mut kafka_List_t {
    let elements = nodes.iter().map(|node| box_node(node.clone()) as *mut c_void).collect();
    box_list(elements, Some(destroy_boxed::<NodeInner>))
}

/// Reads a list of `const kafka_common_Node_t *` into owned copies; a
/// null list or element panics.
///
/// # Safety
///
/// `list` must be null or a valid list whose elements are node handles.
pub(crate) unsafe fn list_nodes(list: *const kafka_List_t, param: &'static str) -> Vec<Node> {
    // SAFETY: Per this function's `# Safety`, `list` is null or a valid list handle, as
    // `require_list` requires; the slice is used only within this call, while nothing mutates the
    // list.
    unsafe { require_list(list, param) }
        .iter()
        .map(|&element| {
            // SAFETY: Per this function's `# Safety`, every element of `list` is a node handle, as
            // `node_ref` requires; the node is cloned, so the borrow lasts for this call only.
            unsafe { node_ref(require_element(element, param) as *const kafka_common_Node_t, param) }.clone()
        })
        .collect()
}

/// Creates a node with no rack, not fenced.
///
/// WARNING: `NULL` `host` panics; Java stores `null`.
///
/// # Parameters
///
/// - `id` - the node id
/// - `host` - the host name
/// - `port` - the port
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `host` is `NULL`
///
/// # Safety
///
/// `host` must be a valid NUL-terminated string. The returned handle is owned, freed with
/// `kafka_common_Node_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Node_new(id: i32, host: *const c_char, port: i32) -> *mut kafka_common_Node_t {
    // SAFETY: Per this function's `# Safety`, `host` is a valid NUL-terminated string, as
    // `require_str` requires; it is copied into an owned `String`, so nothing borrows it after
    // this call.
    box_node(Node::new(id, unsafe { require_str(host, "host") }, port))
}

/// Creates a node that is not fenced.
///
/// WARNING: `NULL` `host` panics; Java stores `null`.
///
/// # Parameters
///
/// - `id` - the node id
/// - `host` - the host name
/// - `port` - the port
/// - `rack` - the rack, or `NULL` for none
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `host` is `NULL`
///
/// # Safety
///
/// `host` must be a valid NUL-terminated string and `rack` `NULL` or one. The returned handle is
/// owned, freed with `kafka_common_Node_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Node_with_rack(
    id: i32,
    host: *const c_char,
    port: i32,
    rack: *const c_char,
) -> *mut kafka_common_Node_t {
    // SAFETY: Per this function's `# Safety`, `host` is a valid NUL-terminated string, as
    // `require_str` requires, and `rack` null or one, as `c_str_to_option` requires; both are
    // copied into owned values, so nothing borrows them after this call.
    box_node(Node::with_rack(id, unsafe { require_str(host, "host") }, port, unsafe {
        c_str_to_option(rack)
    }))
}

/// Creates a node.
///
/// WARNING: `NULL` `host` panics; Java stores `null`.
///
/// # Parameters
///
/// - `id` - the node id
/// - `host` - the host name
/// - `port` - the port
/// - `rack` - the rack, or `NULL` for none
/// - `is_fenced` - 1 if the node is fenced, else 0
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `host` is `NULL`
///
/// # Safety
///
/// `host` must be a valid NUL-terminated string and `rack` `NULL` or one. The returned handle is
/// owned, freed with `kafka_common_Node_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Node_with_rack_is_fenced(
    id: i32,
    host: *const c_char,
    port: i32,
    rack: *const c_char,
    is_fenced: i8,
) -> *mut kafka_common_Node_t {
    box_node(Node::with_rack_is_fenced(
        id,
        // SAFETY: Per this function's `# Safety`, `host` is a valid NUL-terminated string, as
        // `require_str` requires; it is copied into an owned `String`, so nothing borrows it
        // after this call.
        unsafe { require_str(host, "host") },
        port,
        // SAFETY: Per this function's `# Safety`, `rack` is null or a valid NUL-terminated string,
        // as `c_str_to_option` requires; it is copied into an owned value, so nothing borrows it
        // after this call.
        unsafe { c_str_to_option(rack) },
        is_fenced != 0,
    ))
}

/// Returns the shared "no node" instance (id -1, empty host, port -1), a static singleton never
/// freed.
///
/// # Returns
///
/// The shared "no node" instance (id -1, empty host, port -1), a static singleton never
/// freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_Node_no_node() -> *const kafka_common_Node_t {
    NO_NODE.as_ptr()
}

/// Check whether this node is empty, which may be the case if `kafka_common_Node_no_node` is used as a placeholder
/// in a response payload with an error.
///
/// # Returns
///
/// 1 if it is, 0 otherwise
///
/// # Safety
///
/// `self_` must be a valid node handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Node_is_empty(self_: *const kafka_common_Node_t) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid node handle, as `node_ref`
    // requires; the reference is used only within this call.
    i8::from(unsafe { node_ref(self_, "self_") }.is_empty())
}

/// Returns the node id of this node.
///
/// # Returns
///
/// The node id of this node.
///
/// # Safety
///
/// `self_` must be a valid node handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Node_id(self_: *const kafka_common_Node_t) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid node handle, as `node_ref`
    // requires; the reference is used only within this call.
    unsafe { node_ref(self_, "self_") }.id()
}

/// Returns the string representation of the node id.
/// Typically, the integer id is used to serialize over the wire, the string representation is used as an
/// identifier with NetworkClient code
///
/// # Returns
///
/// The string representation of the node id.
/// Typically, the integer id is used to serialize over the wire, the string representation is used as an
/// identifier with NetworkClient code
///
/// # Safety
///
/// `self_` must be a valid node handle.
/// The string is borrowed from the handle, valid until it is destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Node_id_string(self_: *const kafka_common_Node_t) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid node handle, so it points at a
    // live `NodeInner`: the `Box::into_raw` of `box_node`, the `static` `NO_NODE`, which is never
    // dropped, or one a holder (`PartitionInfo`, `Cluster`, `TopicPartitionInfo`, the admin
    // descriptions) stores and hands out through `NodeInner::as_ptr`, which lives as long as that
    // holder. No call mutates a `NodeInner`, so the shared reference is sound for this call. The
    // string returned is the inner's own `id_string_c`, so it lives as long as the handle; that is
    // the rustdoc's "borrowed from the handle".
    unsafe { require_ref::<_, NodeInner>(self_, "self_") }.id_string_c.as_ptr()
}

/// Returns the host name for this node
///
/// # Returns
///
/// The host name for this node
///
/// # Safety
///
/// `self_` must be a valid node handle.
/// The string is borrowed from the handle, valid until it is destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Node_host(self_: *const kafka_common_Node_t) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid node handle, so it points at a
    // live `NodeInner`: the `Box::into_raw` of `box_node`, the `static` `NO_NODE`, which is never
    // dropped, or one a holder (`PartitionInfo`, `Cluster`, `TopicPartitionInfo`, the admin
    // descriptions) stores and hands out through `NodeInner::as_ptr`, which lives as long as that
    // holder. No call mutates a `NodeInner`, so the shared reference is sound for this call. The
    // string returned is the inner's own `host_c`, so it lives as long as the handle; that is the
    // rustdoc's "borrowed from the handle and valid until it is destroyed".
    unsafe { require_ref::<_, NodeInner>(self_, "self_") }.host_c.as_ptr()
}

/// Returns the port for this node.
///
/// # Returns
///
/// The port for this node.
///
/// # Safety
///
/// `self_` must be a valid node handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Node_port(self_: *const kafka_common_Node_t) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid node handle, as `node_ref`
    // requires; the reference is used only within this call.
    unsafe { node_ref(self_, "self_") }.port()
}

/// Returns 1 if this node has a defined rack, else 0.
///
/// # Returns
///
/// 1 if this node has a defined rack, else 0.
///
/// # Safety
///
/// `self_` must be a valid node handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Node_has_rack(self_: *const kafka_common_Node_t) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid node handle, as `node_ref`
    // requires; the reference is used only within this call.
    i8::from(unsafe { node_ref(self_, "self_") }.has_rack())
}

/// The rack for this node
///
/// # Returns
///
/// The rack, or `NULL` when the node has none.
///
/// # Safety
///
/// `self_` must be a valid node handle.
/// The string is borrowed from the handle, valid until it is destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Node_rack(self_: *const kafka_common_Node_t) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid node handle, so it points at a
    // live `NodeInner`: the `Box::into_raw` of `box_node`, the `static` `NO_NODE`, which is never
    // dropped, or one a holder (`PartitionInfo`, `Cluster`, `TopicPartitionInfo`, the admin
    // descriptions) stores and hands out through `NodeInner::as_ptr`, which lives as long as that
    // holder. No call mutates a `NodeInner`, so the shared reference is sound for this call. The
    // string returned is the inner's own `rack_c`, so it lives as long as the handle; that is the
    // rustdoc's "borrowed from the handle".
    unsafe { require_ref::<_, NodeInner>(self_, "self_") }
        .rack_c
        .as_ref()
        .map_or(ptr::null(), |rack| rack.as_ptr())
}

/// Returns whether this node is fenced: 1 if it is, else 0.
///
/// This applies to broker nodes only. For controller quorum nodes, this field
/// is not relevant and is defined to be 0.
///
/// # Returns
///
/// Whether this node is fenced: 1 if it is, else 0.
///
/// # Safety
///
/// `self_` must be a valid node handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Node_is_fenced(self_: *const kafka_common_Node_t) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid node handle, as `node_ref`
    // requires; the reference is used only within this call.
    i8::from(unsafe { node_ref(self_, "self_") }.is_fenced())
}

/// Returns `host:port (id: idString rack: rack isFenced: isFenced)`.
///
/// # Returns
///
/// `host:port (id: idString rack: rack isFenced: isFenced)`.
///
/// # Safety
///
/// `self_` must be a valid node handle.
/// The returned string is owned, freed with `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Node_to_string(self_: *const kafka_common_Node_t) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid node handle, as `node_ref`
    // requires; the reference is used only within this call, and the text is copied into an owned
    // string.
    into_c_string(&unsafe { node_ref(self_, "self_") }.to_string())
}

/// Frees an owned node handle. Null is a no-op; the `noNode()` singleton and
/// the nodes borrowed from another handle are never passed here.
///
/// # Safety
///
/// `self_` must be null or an owned node handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Node_destroy(self_: *mut kafka_common_Node_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // node handle not yet destroyed, i.e. the `Box::into_raw` of `box_node`, so `Box::from_raw`
        // reclaims it exactly once. The `NO_NODE` singleton and the nodes borrowed from a holder
        // are never passed here, as the rustdoc states.
        drop(unsafe { Box::from_raw(self_ as *mut NodeInner) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::CStr;

    use super::*;
    use crate::ffi::util::{kafka_List_destroy, kafka_List_size, kafka_string_destroy};

    #[test]
    fn getters_borrow_cached_strings_and_rack_is_nullable() {
        let host = CString::new("broker-1").unwrap();
        let rack = CString::new("rack-a").unwrap();
        // SAFETY: Test code: `host` and `rack` outlive the constructors, which copy them; each node
        // comes from a constructor and is destroyed once, after the strings it lends and the string
        // from `to_string`, itself destroyed once, are read.
        unsafe {
            let plain = kafka_common_Node_new(1, host.as_ptr(), 9092);
            assert_eq!(kafka_common_Node_id(plain), 1);
            assert_eq!(CStr::from_ptr(kafka_common_Node_id_string(plain)).to_str().unwrap(), "1");
            assert_eq!(CStr::from_ptr(kafka_common_Node_host(plain)).to_str().unwrap(), "broker-1");
            assert_eq!(kafka_common_Node_port(plain), 9092);
            assert_eq!(kafka_common_Node_has_rack(plain), 0);
            assert!(kafka_common_Node_rack(plain).is_null());
            assert_eq!(kafka_common_Node_is_fenced(plain), 0);
            assert_eq!(kafka_common_Node_is_empty(plain), 0);
            kafka_common_Node_destroy(plain);

            let racked = kafka_common_Node_with_rack_is_fenced(2, host.as_ptr(), 9093, rack.as_ptr(), 1);
            assert_eq!(kafka_common_Node_has_rack(racked), 1);
            assert_eq!(CStr::from_ptr(kafka_common_Node_rack(racked)).to_str().unwrap(), "rack-a");
            assert_eq!(kafka_common_Node_is_fenced(racked), 1);
            let s = kafka_common_Node_to_string(racked);
            assert_eq!(
                CStr::from_ptr(s).to_str().unwrap(),
                Node::with_rack_is_fenced(2, "broker-1".to_string(), 9093, Some("rack-a".to_string()), true)
                    .to_string()
            );
            kafka_string_destroy(s);
            kafka_common_Node_destroy(racked);
            kafka_common_Node_destroy(ptr::null_mut());
        }
    }

    #[test]
    fn no_node_is_a_shared_empty_singleton() {
        let a = kafka_common_Node_no_node();
        let b = kafka_common_Node_no_node();
        assert_eq!(a, b);
        // SAFETY: Test code: `a` is the `NO_NODE` singleton, which is never dropped.
        unsafe {
            assert_eq!(kafka_common_Node_is_empty(a), 1);
            assert_eq!(kafka_common_Node_id(a), -1);
            assert!(optional_node(ptr::null()).is_none());
            assert_eq!(optional_node(a).as_ref(), Some(Node::no_node()));
        }
    }

    #[test]
    fn node_list_round_trips_owned_copies() {
        let nodes = [
            Node::new(1, "h1".to_string(), 1),
            Node::with_rack(2, "h2".to_string(), 2, Some("r".into())),
        ];
        let list = node_list(&nodes);
        // SAFETY: Test code: `list` comes from `node_list`, whose elements are node handles, and is
        // destroyed once, after `list_nodes` reads it.
        unsafe {
            assert_eq!(kafka_List_size(list), 2);
            assert_eq!(list_nodes(list, "value"), nodes.to_vec());
            assert_eq!(
                crate::ffi::precondition::caught(|| {
                    list_nodes(ptr::null(), "value");
                })
                .message(),
                "value must not be null"
            );
            kafka_List_destroy(list);
        }
    }
}
