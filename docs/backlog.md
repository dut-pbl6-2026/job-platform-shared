# Backlog — SharedKernel debt (PBL6-11)

> Sprint 1 đủ dùng (Auth chỉ cần `Entity` + `Result` + `JwtOptions`). Các mục dưới là nợ kỹ thuật, fix ở Sprint 2+ khi có consumer đầu tiên. Format theo `job-platform-docs/docs/backlog.md`: File + Log + Fix.

## 1) Result chỉ có string Error
- File: `src/SharedKernel/Result.cs:9,21`
- Log: thiếu `Code`, multi-error validation, `Map/Match/Combine`; `Value` là `T?` awkward với value-type; `new Failure` che `base.Failure` dễ nhầm.
- Fix (Sprint 2, khi job/app-svc cần validation): thêm `Error` type + `Map/Match`, giữ compat 0.x.

## 2) Entity thiếu DomainEvents
- File: `src/SharedKernel/Entity.cs`
- Log: SRS 8.5 cần `job.created|updated|deleted|application.submitted|updated` nhưng base chưa có `AddDomainEvent/Clear`.
- Fix (Sprint 2, cùng job-svc): thêm `List<IDomainEvent>` + `IDomainEvent` base, không breaking.

## 3) DateTime.UtcNow trực tiếp, khó test thời gian
- File: `src/SharedKernel/Entity.cs:9-11`
- Log: `CreatedAt/UpdatedAt=UtcNow` + `Touch()` gọi clock tĩnh → không mock được thời gian trong test.
- Fix (Sprint 2): chấp nhận hoặc abstract qua `TimeProvider`; effort nhỏ.

## 4) JwtOptions chưa validate
- File: `src/SharedKernel/JwtOptions.cs`
- Log: `ExpiresMinutes` không check `>0`; chưa có `IValidateOptions<JwtOptions>`.
- Fix (Sprint 2): thêm `IValidateOptions<JwtOptions>` phía consumer hoặc DataAnnotations, không đổi shape.

## 5) Thiếu blocks sẽ bị duplicate
- File: (chưa có) `PagedResult/Pagination`, `Guard`
- Log: sang Sprint 2 (search/pagination) mỗi svc sẽ tự chế nếu kernel không có → mất tác dụng shared.
- Fix (Sprint 2): bổ sung từng cái khi có consumer đầu tiên, bump minor.
