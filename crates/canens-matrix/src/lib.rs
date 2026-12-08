// SPDX-License-Identifier: AGPL-3.0-or-later

//! Matrix client: login, sync and call signalling for Canens.

// Linked for the later Matrix tasks; they only reach the build graph here.
use matrix_rtc_call_sdk as _;
use matrix_sdk as _;
use matrix_sdk_ui as _;
use thiserror as _;
