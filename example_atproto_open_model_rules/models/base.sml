ActionName = GetActionName()

UserId: Entity[str] = EntityJson(
  type='UserId',
  path='$.did',
  required=False,
)

OperationKind: Optional[str] = JsonData(
  path='$.commit.operation',
  required=False,
)

IsOperation = OperationKind != None
