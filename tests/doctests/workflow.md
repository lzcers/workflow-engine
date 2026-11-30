省略类型声明仍会拒绝输入输出不匹配的透传边：
```compile_fail
use workflow_engine::{Node, NodeError, workflow};
struct Number;
impl Node<()> for Number {
    type In = i32;
    type Out = i32;
    async fn execute(&self, _: &mut (), input: i32) -> Result<i32, NodeError> { Ok(input) }
}
struct Text;
impl Node<()> for Text {
    type In = String;
    type Out = String;
    async fn execute(&self, _: &mut (), input: String) -> Result<String, NodeError> { Ok(input) }
}
let _ = workflow!(
    workflow_id: "example";
    title: "示例工作流";
    context: ();
    nodes {
        #[title = "数字"]
        #[description = "输出数字"]
        a => Number,
        b => Text,
    }
    edges { a -> b, }
);
```
直接边的目标输入为数字时，转换闭包返回数字列表会编译失败：
```compile_fail
use workflow_engine::{Node, NodeError, workflow};
struct Number;
impl Node<()> for Number {
    type In = i32;
    type Out = i32;
    async fn execute(&self, _: &mut (), input: i32) -> Result<i32, NodeError> { Ok(input) }
}
let _ = workflow!(
    workflow_id: "example";
    title: "示例工作流";
    context: ();
    nodes {
        a => Number,
        #[description = "接收数字"]
        #[title = "目标"]
        b => Number,
    }
    edges { a -> b |> |_| vec![1_i32], }
);
```
同一属性不能重复声明：
```compile_fail
use serde::{Deserialize, Serialize};
use workflow_engine::{JoinInput, JoinNode, workflow};
#[derive(Serialize, Deserialize, JoinInput)]
struct Empty {}
let _ = workflow!(
    workflow_id: "example";
    title: "示例工作流";
    context: ();
    nodes {
        #[title = "第一个标题"]
        #[title = "第二个标题"]
        join => JoinNode::<Empty>::new(),
    }
    edges {}
);
```
未知属性会在编译期报错，不会被静默忽略：
```compile_fail
use serde::{Deserialize, Serialize};
use workflow_engine::{JoinInput, JoinNode, workflow};
#[derive(Serialize, Deserialize, JoinInput)]
struct Empty {}
let _ = workflow!(
    workflow_id: "example";
    title: "示例工作流";
    context: ();
    nodes {
        #[titel = "拼错的标题属性"]
        join => JoinNode::<Empty>::new(),
    }
    edges {}
);
```

可选的普通单值字段需要 Serde 默认值。以下声明在派生时失败。

```compile_fail,E0308
use serde::{Deserialize, Serialize};
use workflow_engine::JoinInput;
#[derive(Serialize, Deserialize, JoinInput)]
struct Summary {
    id: u32,
    #[join(optional)]
    count: u32,
}
```

给可选字段指定自定义反序列化函数时，也需要声明缺字段默认值。

```compile_fail
use serde::{Deserialize, Serialize};
use workflow_engine::JoinInput;
#[derive(Serialize, Deserialize, JoinInput)]
struct Summary {
    #[serde(deserialize_with = "Deserialize::deserialize")]
    count: Option<u32>,
}
```

JOIN 按结构体字段组装输入。`serde(from)` 让 Serde 先读取另一种类型，因此派生时会报错。

```compile_fail
use serde::{Deserialize, Serialize};
use workflow_engine::JoinInput;
#[derive(Serialize, Deserialize, JoinInput)]
#[serde(from = "String")]
struct Message { text: String }
impl From<String> for Message {
    fn from(text: String) -> Self { Self { text } }
}
```

`serde(try_from)` 同样会把输入交给另一种类型反序列化。

```compile_fail
use serde::{Deserialize, Serialize};
use workflow_engine::JoinInput;
#[derive(Serialize, Deserialize, JoinInput)]
#[serde(try_from = "String")]
struct Count { value: u32 }
impl TryFrom<String> for Count {
    type Error = std::num::ParseIntError;
    fn try_from(text: String) -> Result<Self, Self::Error> {
        Ok(Self { value: text.parse()? })
    }
}
```
