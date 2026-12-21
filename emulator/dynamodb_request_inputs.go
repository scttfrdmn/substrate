package emulator

// The request shapes of the DynamoDB operations whose IAM actions depend on what the request
// carries. Each is decoded by its handler and by authorization alike ([iamActions]), so the
// two read one body the same way: encoding/json matches member names case-insensitively and
// keeps the last of a repeated member, and a decode both share cannot be read as one
// operation by authorization and performed as another by the handler (#1793).

// dynamoDBTransactWriteItemsInput is the request of TransactWriteItems.
type dynamoDBTransactWriteItemsInput struct {
	TransactItems []dynamoDBTransactWriteItem `json:"TransactItems"`
}

// dynamoDBTransactWriteItem is one entry of a TransactWriteItems request. The handler
// performs the member [dynamoDBTransactWriteItem.kind] names and ignores any other.
type dynamoDBTransactWriteItem struct {
	Put *struct {
		TableName                 string                     `json:"TableName"`
		Item                      map[string]*AttributeValue `json:"Item"`
		ConditionExpression       string                     `json:"ConditionExpression"`
		ExpressionAttributeNames  map[string]string          `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues map[string]*AttributeValue `json:"ExpressionAttributeValues"`
	} `json:"Put"`
	Update *struct {
		TableName                 string                     `json:"TableName"`
		Key                       map[string]*AttributeValue `json:"Key"`
		UpdateExpression          string                     `json:"UpdateExpression"`
		ConditionExpression       string                     `json:"ConditionExpression"`
		ExpressionAttributeNames  map[string]string          `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues map[string]*AttributeValue `json:"ExpressionAttributeValues"`
	} `json:"Update"`
	Delete *struct {
		TableName                 string                     `json:"TableName"`
		Key                       map[string]*AttributeValue `json:"Key"`
		ConditionExpression       string                     `json:"ConditionExpression"`
		ExpressionAttributeNames  map[string]string          `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues map[string]*AttributeValue `json:"ExpressionAttributeValues"`
	} `json:"Delete"`
	ConditionCheck *struct {
		TableName                 string                     `json:"TableName"`
		Key                       map[string]*AttributeValue `json:"Key"`
		ConditionExpression       string                     `json:"ConditionExpression"`
		ExpressionAttributeNames  map[string]string          `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues map[string]*AttributeValue `json:"ExpressionAttributeValues"`
	} `json:"ConditionCheck"`
}

// kind returns the member the handler performs: the first present of Put, Update, Delete
// and ConditionCheck, in that order, or "" for an entry naming none, which the handler
// skips.
func (ti dynamoDBTransactWriteItem) kind() string {
	switch {
	case ti.Put != nil:
		return "Put"
	case ti.Update != nil:
		return "Update"
	case ti.Delete != nil:
		return "Delete"
	case ti.ConditionCheck != nil:
		return "ConditionCheck"
	}
	return ""
}

// dynamoDBExecuteStatementInput is the request of ExecuteStatement.
type dynamoDBExecuteStatementInput struct {
	Statement  string            `json:"Statement"`
	Parameters []*AttributeValue `json:"Parameters"`
	NextToken  string            `json:"NextToken"`
}

// dynamoDBBatchExecuteStatementInput is the request of BatchExecuteStatement.
type dynamoDBBatchExecuteStatementInput struct {
	Statements []struct {
		Statement  string            `json:"Statement"`
		Parameters []*AttributeValue `json:"Parameters"`
	} `json:"Statements"`
}
