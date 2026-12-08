package migrate

import "strconv"

// 示例：v1 用字符串 amount 存金额，v2 拆成整数分 amount_cents
// 并增加 derived 字段。两个变换互为逆运算：
//
//	Forward : amount(元字符串) -> amount_cents(分) + derived
//	Backward: amount_cents      -> amount(元字符串)，丢弃 derived
const (
	FieldAmount      = "amount"
	FieldAmountCents = "amount_cents"
	FieldDerived     = "derived"
)

func ExampleRegistry() *Registry {
	reg := NewRegistry()
	_ = reg.Register(SchemaVersion{Version: 1, Name: "v1-amount-string"}, Transform{
		Forward: func(rec Record) Record {
			out := rec.clone()
			if raw, ok := out.Data[FieldAmount]; ok {
				if yuan, err := strconv.ParseFloat(raw, 64); err == nil {
					out.Data[FieldAmountCents] = strconv.FormatInt(int64(yuan*100+0.5), 10)
				}
				delete(out.Data, FieldAmount)
			}
			out.Data[FieldDerived] = "1"
			return out
		},
		Backward: func(rec Record) Record {
			out := rec.clone()
			if raw, ok := out.Data[FieldAmountCents]; ok {
				if cents, err := strconv.ParseInt(raw, 10, 64); err == nil {
					out.Data[FieldAmount] = strconv.FormatFloat(float64(cents)/100.0, 'f', 2, 64)
				}
				delete(out.Data, FieldAmountCents)
			}
			delete(out.Data, FieldDerived)
			return out
		},
	})
	_ = reg.Register(SchemaVersion{Version: 2, Name: "v2-amount-cents"}, Transform{})
	return reg
}

// V1Record 构造一条 v1 写入。
func V1Record(id, amount string, version int64, deleted bool) Record {
	return Record{
		ID: id, Version: version, Deleted: deleted,
		Data: map[string]string{FieldAmount: amount, "name": "acct-" + id},
	}
}
