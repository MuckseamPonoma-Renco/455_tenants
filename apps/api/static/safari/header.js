// ==UserScript==
// @name        Tenant 311 Review
// @namespace   TENANT_ORIGIN/phone-311/
// @version     1.0.3
// @updateURL   TENANT_ORIGIN/phone-311/311-review.user.js
// @description Prepare a requested elevator complaint in this Safari tab and return its city receipt.
// @match       TENANT_ORIGIN/phone-311/start*
// @match       https://portal.311.nyc.gov/
// @match       https://portal.311.nyc.gov/article/*
// @match       https://portal.311.nyc.gov/servicerequest-create/*
// @match       https://portal.311.nyc.gov/sr-summary*
// @noframes
// @run-at      document-start
// @inject-into content
// @grant       GM.getTab
// @grant       GM.saveTab
// @grant       GM.getValue
// @grant       GM.listValues
// @grant       GM.setValue
// @grant       GM.deleteValue
// @grant       GM.xmlHttpRequest
// ==/UserScript==
