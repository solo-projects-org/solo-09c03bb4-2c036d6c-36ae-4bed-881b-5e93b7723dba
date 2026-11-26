(function () {
  "use strict";

  var checks = Array.prototype.slice.call(
    document.querySelectorAll(".record-check:not(:disabled)")
  );
  var selectAll = document.getElementById("selectAll");
  var countEl = document.getElementById("selectedCount");
  var buildBtn = document.getElementById("buildBtn");

  function checkedBoxes() {
    return checks.filter(function (cb) {
      return cb.checked;
    });
  }

  function refresh() {
    var n = checkedBoxes().length;
    if (countEl) countEl.textContent = String(n);
    if (selectAll) {
      selectAll.checked = checks.length > 0 && n === checks.length;
      selectAll.indeterminate = n > 0 && n < checks.length;
    }
    if (buildBtn) {
      buildBtn.disabled = n === 0;
      buildBtn.textContent =
        n > 0 ? "生成交接 WARC 整包（" + n + " 条）" : "请先勾选复访记录";
    }
  }

  checks.forEach(function (cb) {
    cb.addEventListener("change", refresh);
  });

  if (selectAll) {
    selectAll.addEventListener("change", function () {
      checks.forEach(function (cb) {
        cb.checked = selectAll.checked;
      });
      refresh();
    });
  }

  refresh();

  // Before submitting the checkbox form, make sure the clicked submit button
  // label already includes count; nothing else needed (server keeps state).
  var buildForm = document.getElementById("buildForm");
  if (buildForm) {
    buildForm.addEventListener("submit", function () {
      if (checkedBoxes().length === 0) {
        window.alert("请至少勾选一条复访记录");
        event.preventDefault();
      }
    });
  }
})();
