//! The functions a query can use. `orm/contract/olap/functions.json` is the list, and
//! `tests/plan_contract.rs` fails when this file and the list differ in a name, a kind of function or a
//! signature. The signature is also what `plan` and `check` read arguments by, so it can't drift.

/// Where a function stands in the list, which decides where a query can use it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Section {
    Math,
    Compare,
    Logic,
    EmptyValues,
    Text,
    Dates,
    Convert,
    ListsRecords,
    Totals,
    OtherRows,
}

impl Section {
    pub fn name(self) -> &'static str {
        match self {
            Self::Math => "math",
            Self::Compare => "compare",
            Self::Logic => "logic",
            Self::EmptyValues => "empty values",
            Self::Text => "text",
            Self::Dates => "dates",
            Self::Convert => "convert",
            Self::ListsRecords => "lists and records",
            Self::Totals => "totals",
            Self::OtherRows => "other rows",
        }
    }
}

macro_rules! functions {
    ($($section:ident { $($variant:ident $name:literal $signature:literal)+ })+) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum Function { $($($variant,)+)+ }

        impl Function {
            pub const ALL: &'static [Self] = &[$($(Self::$variant,)+)+];

            pub fn name(self) -> &'static str {
                match self { $($(Self::$variant => $name,)+)+ }
            }

            pub fn parse(name: &str) -> Option<Self> {
                match name { $($($name => Some(Self::$variant),)+)+ _ => None }
            }

            /// Arguments and result, word for word as in the list.
            pub fn signature(self) -> &'static str {
                match self { $($(Self::$variant => $signature,)+)+ }
            }

            pub fn section(self) -> Section {
                match self { $($(Self::$variant)|+ => Section::$section,)+ }
            }
        }
    };
}

functions! {
    Math {
        Add "add" "num num -> widest"
        Sub "sub" "num num -> widest"
        Mul "mul" "num num -> widest"
        Div "div" "num num -> decimal if one is decimal, else float"
        Floordiv "floordiv" "int int -> int"
        Mod "mod" "num num -> widest"
        Neg "neg" "num -> same"
        Abs "abs" "num -> same"
        Round "round" "num int? -> same"
        Floor "floor" "num -> int"
        Ceil "ceil" "num -> int"
        Sqrt "sqrt" "num -> float"
        Pow "pow" "num num -> float"
        Exp "exp" "num -> float"
        Ln "ln" "num -> float or empty"
        Log10 "log10" "num -> float or empty"
        Log2 "log2" "num -> float or empty"
        Sign "sign" "num -> int"
        Sin "sin" "num -> float"
        Cos "cos" "num -> float"
        Tan "tan" "num -> float"
        Atan2 "atan2" "num num -> float"
    }
    Compare {
        Eq "eq" "any same -> bool"
        Ne "ne" "any same -> bool"
        Lt "lt" "any same -> bool"
        Le "le" "any same -> bool"
        Gt "gt" "any same -> bool"
        Ge "ge" "any same -> bool"
        Between "between" "any same same -> bool"
        IsIn "is_in" "any literal* -> bool"
        IsNull "is_null" "any -> bool, never empty"
        SameAs "same_as" "any same -> bool, never empty: two empty values are the same"
        Greatest "greatest" "any same* -> same, skips empty values"
        Least "least" "any same* -> same, skips empty values"
    }
    Logic {
        And "and" "bool bool -> bool, false and empty is false"
        Or "or" "bool bool -> bool, true or empty is true"
        Not "not" "bool -> bool"
        When "when" "(bool any)* any? -> same, empty when no case matches and there is no last value"
    }
    EmptyValues {
        FillNull "fill_null" "any same -> same"
        NullIf "null_if" "any same -> same or empty"
    }
    Text {
        Lower "lower" "text -> text"
        Upper "upper" "text -> text"
        Title "title" "text -> text"
        Trim "trim" "text -> text"
        TrimStart "trim_start" "text -> text"
        TrimEnd "trim_end" "text -> text"
        Length "length" "text -> int, in characters"
        Contains "contains" "text text -> bool"
        StartsWith "starts_with" "text text -> bool"
        EndsWith "ends_with" "text text -> bool"
        Find "find" "text text -> int, from 0, -1 when absent"
        Matches "matches" "text pattern -> bool"
        Extract "extract" "text pattern int? -> text or empty"
        Replace "replace" "text text text -> text"
        ReplaceMatches "replace_matches" "text pattern text -> text"
        Slice "slice" "text int int? -> text, from 0"
        Split "split" "text text -> list of text"
        Concat "concat" "text text* -> text"
        PadStart "pad_start" "text int text? -> text"
        PadEnd "pad_end" "text int text? -> text"
        Repeat "repeat" "text int -> text"
        Reverse "reverse" "text -> text"
        Sha256 "sha256" "text -> text, 64 hexadecimal digits"
    }
    Dates {
        Trunc "trunc" "date|timestamp unit -> date"
        TruncTime "trunc_time" "timestamp unit -> timestamp, unit is hour, minute or second"
        Year "year" "date|timestamp -> int"
        Quarter "quarter" "date|timestamp -> int"
        Month "month" "date|timestamp -> int, 1 to 12"
        Week "week" "date|timestamp -> int, ISO week"
        Day "day" "date|timestamp -> int"
        Weekday "weekday" "date|timestamp -> int, Monday is 1"
        DayOfYear "day_of_year" "date|timestamp -> int"
        Hour "hour" "timestamp -> int"
        Minute "minute" "timestamp -> int"
        Second "second" "timestamp -> int"
        AddDays "add_days" "date|timestamp int -> same"
        AddMonths "add_months" "date|timestamp int -> same"
        AddSeconds "add_seconds" "timestamp int -> timestamp"
        DaysUntil "days_until" "date|timestamp date|timestamp -> int"
        MonthsUntil "months_until" "date|timestamp date|timestamp -> int, whole months"
        SecondsUntil "seconds_until" "timestamp timestamp -> int"
        LastDay "last_day" "date|timestamp -> date"
        Format "format" "date|timestamp pattern -> text"
        InZone "in_zone" "timestamp zone -> timestamp, the clock on the wall there"
    }
    Convert {
        ToText "to_text" "any -> text"
        ToInt "to_int" "any errors? -> int"
        ToFloat "to_float" "any errors? -> float"
        ToDecimal "to_decimal" "any digits scale errors? -> decimal"
        ToBool "to_bool" "any errors? -> bool"
        ToDate "to_date" "text|timestamp pattern? errors? -> date"
        ToTimestamp "to_timestamp" "text|date|int pattern? errors? -> timestamp"
    }
    ListsRecords {
        ListLength "list_length" "list -> int"
        ListContains "list_contains" "list any -> bool"
        ListGet "list_get" "list int -> any or empty, from 0"
        Field "field" "record name -> any"
    }
    Totals {
        CountRows "count_rows" "-> int, never empty"
        Count "count" "any -> int, never empty"
        CountDistinct "count_distinct" "any* error? -> int, never empty"
        Sum "sum" "num -> same, decimals keep their scale with 38 digits"
        Avg "avg" "num -> decimal with 4 more decimals if decimal, else float"
        Min "min" "any -> same"
        Max "max" "any -> same"
        Percentile "percentile" "num float error? -> same if a value, else between the two nearest"
        Stddev "stddev" "num -> float"
        Variance "variance" "num -> float"
        Correlation "correlation" "num num -> float"
        Any "any" "bool -> bool"
        All "all" "bool -> bool"
        MinBy "min_by" "any any -> same as the first"
        MaxBy "max_by" "any any -> same as the first"
        ToList "to_list" "any -> list, never empty"
    }
    OtherRows {
        RowNumber "row_number" "-> int, needs an order"
        Rank "rank" "-> int, needs an order"
        DenseRank "dense_rank" "-> int, needs an order"
        Buckets "buckets" "int -> int, needs an order"
        Previous "previous" "any int? same? -> same or empty, needs an order"
        Next "next" "any int? same? -> same or empty, needs an order"
        First "first" "any -> same, needs an order"
        Last "last" "any -> same, needs an order"
    }
}

impl Function {
    /// One value for many rows.
    pub fn is_total(self) -> bool {
        self.section() == Section::Totals
    }

    /// Looks at the rows around this one, so it only works inside `over`.
    pub fn needs_over(self) -> bool {
        self.section() == Section::OtherRows
    }

    /// The words before the arrow, such as `text int?`.
    pub fn parameters(self) -> &'static str {
        self.signature()
            .split_once("->")
            .map_or("", |(parameters, _)| parameters.trim())
    }
}

impl serde::Serialize for Function {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.name())
    }
}

impl<'de> serde::Deserialize<'de> for Function {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = <std::borrow::Cow<'de, str>>::deserialize(deserializer)?;
        Self::parse(&name).ok_or_else(|| serde::de::Error::custom("unknown function"))
    }
}
